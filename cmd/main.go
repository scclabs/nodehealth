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
	"flag"
	"os"
	"strings"
	"time"

	_ "k8s.io/client-go/plugin/pkg/client/auth"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/client-go/kubernetes"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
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

func main() {
	var (
		metricsAddr              string
		secureMetrics            bool
		enableHTTP2              bool
		probeAddr                string
		enableLeaderElection     bool
		unhealthyConditions      string
		unhealthyTaintKey        string
		suspectedTaintKey        string
		poolSelectorStr          string
		maxUnhealthyPercent      int
		maxUnhealthyMin          int
		autoClearHealthy         bool
		allowControlPlane        bool
		minDistinctTasks         int
		aggregationWindow        time.Duration
		diagnosticNamespace      string
		diagnosticImage          string
		diagnosticCommand        string
		diagnosticGPUCount       int
		diagnosticTimeoutSeconds int64
		extraTolerationKeys      string
		minMetricValue           float64
		maxConcurrentReconciles  int
		kubeAPIQPS               float64
		kubeAPIBurst             int
	)

	flag.StringVar(&metricsAddr, "metrics-bind-address", "0",
		"The address the metrics endpoint binds to (:8443 for HTTPS, :8080 for HTTP, or 0 to disable).")
	flag.BoolVar(&secureMetrics, "metrics-secure", true,
		"Serve the metrics endpoint securely via HTTPS with authentication/authorization.")
	flag.BoolVar(&enableHTTP2, "enable-http2", false, "Enable HTTP/2 on the metrics server.")
	flag.StringVar(&probeAddr, "health-probe-bind-address", ":8081", "Health probe bind address.")
	flag.BoolVar(&enableLeaderElection, "leader-elect", false, "Enable leader election.")
	flag.StringVar(&unhealthyConditions, "unhealthy-conditions", "GPUXidError=True,RDMALinkDown=True,GPUHealthy=False",
		"Comma-separated deterministic NodeConditions that trigger permanent quarantine.")
	flag.StringVar(&unhealthyTaintKey, "unhealthy-taint-key", nodehealth.DefaultUnhealthyTaintKey,
		"NoSchedule taint key applied to confirmed unhealthy nodes.")
	flag.StringVar(&suspectedTaintKey, "suspected-taint-key", nodehealth.DefaultSuspectedTaintKey,
		"NoSchedule taint key applied while a suspected node undergoes diagnostic verification.")
	flag.StringVar(&poolSelectorStr, "pool-selector", "",
		"Optional label selector restricting the node pool (e.g. 'node-role.kubernetes.io/gpu=true').")
	flag.IntVar(&maxUnhealthyPercent, "max-unhealthy-percent", 5,
		"Maximum percentage of pool nodes that may be automatically quarantined at once (1-100).")
	flag.IntVar(&maxUnhealthyMin, "max-unhealthy-min", 1,
		"Minimum number of quarantined nodes allowed even in small pools.")
	flag.BoolVar(&autoClearHealthy, "auto-clear-healthy", false,
		"Automatically remove unhealthy-taint-key when deterministic unhealthy conditions clear.")
	flag.BoolVar(&allowControlPlane, "allow-control-plane", false,
		"Allow quarantining control-plane/master nodes (disabled by default for cluster safety).")
	flag.IntVar(&minDistinctTasks, "min-distinct-tasks", 2,
		"Distinct task reports required within aggregation-window before quarantining a suspected node.")
	flag.DurationVar(&aggregationWindow, "aggregation-window", 30*time.Minute,
		"Time window for aggregating suspected NodeReports.")
	flag.StringVar(&diagnosticNamespace, "diagnostic-namespace", "nodehealth-system",
		"Namespace where diagnostic benchmark Jobs run.")
	flag.StringVar(&diagnosticImage, "diagnostic-image", "",
		"Container image for active diagnostic benchmark Jobs.")
	flag.StringVar(&diagnosticCommand, "diagnostic-command", "",
		"Shell command executed by diagnostic benchmark Jobs (defaults to all_reduce_perf).")
	flag.IntVar(&diagnosticGPUCount, "diagnostic-gpu-count", 0,
		"GPUs requested per diagnostic benchmark Job (0 for CPU/mock diagnostics).")
	flag.Int64Var(&diagnosticTimeoutSeconds, "diagnostic-timeout-seconds", 300,
		"ActiveDeadlineSeconds for diagnostic benchmark Jobs.")
	flag.StringVar(&extraTolerationKeys, "extra-toleration-keys", "nvidia.com/gpu",
		"Comma-separated extra taint keys tolerated by diagnostic Jobs.")
	flag.Float64Var(&minMetricValue, "min-metric-value", 0,
		"Minimum benchmark metric required to clear a suspected node (0 skips threshold check).")
	flag.IntVar(&maxConcurrentReconciles, "max-concurrent-reconciles", 4,
		"Maximum concurrent reconciles per controller.")
	flag.Float64Var(&kubeAPIQPS, "kube-api-qps", 50,
		"Client-side QPS limit for requests to the Kubernetes API server.")
	flag.IntVar(&kubeAPIBurst, "kube-api-burst", 100,
		"Client-side burst limit for requests to the Kubernetes API server.")

	opts := zap.Options{Development: false}
	opts.BindFlags(flag.CommandLine)
	flag.Parse()

	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&opts)))

	if maxUnhealthyPercent < 0 || maxUnhealthyPercent > 100 {
		setupLog.Error(nil, "Invalid flag: max-unhealthy-percent must be between 0 and 100", "value", maxUnhealthyPercent)
		os.Exit(1)
	}
	if maxUnhealthyMin < 0 {
		setupLog.Error(nil, "Invalid flag: max-unhealthy-min must be >= 0", "value", maxUnhealthyMin)
		os.Exit(1)
	}
	if kubeAPIQPS <= 0 || kubeAPIBurst <= 0 {
		setupLog.Error(nil, "Invalid flag: kube-api-qps and kube-api-burst must be > 0")
		os.Exit(1)
	}

	condRules, err := nodehealth.ParseConditionRules(splitList(unhealthyConditions))
	if err != nil {
		setupLog.Error(err, "Invalid flag", "flag", "unhealthy-conditions")
		os.Exit(1)
	}

	var poolSel labels.Selector
	if strings.TrimSpace(poolSelectorStr) != "" {
		poolSel, err = labels.Parse(poolSelectorStr)
		if err != nil {
			setupLog.Error(err, "Invalid flag", "flag", "pool-selector")
			os.Exit(1)
		}
	}

	var tlsOpts []func(*tls.Config)
	if !enableHTTP2 {
		tlsOpts = append(tlsOpts, func(c *tls.Config) {
			c.NextProtos = []string{"http/1.1"}
		})
	}
	metricsOpts := metricsserver.Options{
		BindAddress:   metricsAddr,
		SecureServing: secureMetrics,
		TLSOpts:       tlsOpts,
	}
	if secureMetrics {
		metricsOpts.FilterProvider = filters.WithAuthenticationAndAuthorization
	}

	restCfg := ctrl.GetConfigOrDie()
	restCfg.QPS = float32(kubeAPIQPS)
	restCfg.Burst = kubeAPIBurst

	diagSelector := labels.SelectorFromSet(labels.Set{
		nodehealth.ManagedByLabel: nodehealth.ManagedByValue,
	})
	mgr, err := ctrl.NewManager(restCfg, ctrl.Options{
		Scheme:                        scheme,
		Metrics:                       metricsOpts,
		HealthProbeBindAddress:        probeAddr,
		LeaderElection:                enableLeaderElection,
		LeaderElectionID:              "nodehealth.scclabs.dev",
		LeaderElectionReleaseOnCancel: true,
		Cache: cache.Options{
			DefaultTransform: nodehealth.TransformStripHeavyMetadata,
			ByObject: map[client.Object]cache.ByObject{
				&corev1.Node{}: {
					Transform: nodehealth.TransformNodeForCache,
				},
				&corev1.Pod{}: {
					Namespaces: map[string]cache.Config{diagnosticNamespace: {}},
					Label:      diagSelector,
					Transform:  nodehealth.TransformPodForCache,
				},
				&batchv1.Job{}: {
					Namespaces: map[string]cache.Config{diagnosticNamespace: {}},
					Label:      diagSelector,
				},
			},
		},
	})
	if err != nil {
		setupLog.Error(err, "Failed to start nodehealth manager")
		os.Exit(1)
	}

	poolTracker := nodehealth.NewPoolTracker(poolSel, unhealthyTaintKey, suspectedTaintKey)
	reportTracker := nodehealth.NewReportTracker()
	if nodeInformer, err := mgr.GetCache().GetInformer(context.Background(), &corev1.Node{}); err != nil {
		setupLog.Error(err, "Failed to register Node informer handler")
		os.Exit(1)
	} else if _, err := nodeInformer.AddEventHandler(poolTracker); err != nil {
		setupLog.Error(err, "Failed to attach PoolTracker to Node informer")
		os.Exit(1)
	}
	if repInformer, err := mgr.GetCache().GetInformer(context.Background(), &nhv1alpha1.NodeReport{}); err != nil {
		setupLog.Error(err, "Failed to register NodeReport informer handler")
		os.Exit(1)
	} else if _, err := repInformer.AddEventHandler(reportTracker); err != nil {
		setupLog.Error(err, "Failed to attach ReportTracker to NodeReport informer")
		os.Exit(1)
	}

	metrics.Register(mgr.GetCache(), poolTracker, reportTracker, unhealthyTaintKey, suspectedTaintKey)

	kubeClient, err := kubernetes.NewForConfig(mgr.GetConfig())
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

	budget := nodehealth.QuarantineBudget{
		MaxUnhealthyPercent: maxUnhealthyPercent,
		MinAllowed:          maxUnhealthyMin,
		PoolSelector:        poolSel,
		UnhealthyTaintKey:   unhealthyTaintKey,
		SuspectedTaintKey:   suspectedTaintKey,
		Tracker:             poolTracker,
	}

	if err := (&nodehealth.NodeConditionReconciler{
		Client:                  mgr.GetClient(),
		UnhealthyConditions:     condRules,
		UnhealthyTaintKey:       unhealthyTaintKey,
		PoolSelector:            poolSel,
		Budget:                  budget,
		AutoClearHealthy:        autoClearHealthy,
		AllowControlPlane:       allowControlPlane,
		MaxConcurrentReconciles: maxConcurrentReconciles,
	}).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "Failed to create controller", "controller", "nodehealth-conditions")
		os.Exit(1)
	}

	var diagCmd []string
	if strings.TrimSpace(diagnosticCommand) != "" {
		diagCmd = []string{diagnosticCommand}
	}
	if err := (&nodehealth.NodeReportReconciler{
		Client:                   mgr.GetClient(),
		Scheme:                   mgr.GetScheme(),
		LogReader:                podLogReader,
		MinDistinctTasks:         minDistinctTasks,
		AggregationWindow:        aggregationWindow,
		UnhealthyTaintKey:        unhealthyTaintKey,
		SuspectedTaintKey:        suspectedTaintKey,
		PoolSelector:             poolSel,
		AllowControlPlane:        allowControlPlane,
		Budget:                   budget,
		DiagnosticNamespace:      diagnosticNamespace,
		DiagnosticImage:          diagnosticImage,
		DiagnosticCommand:        diagCmd,
		DiagnosticGPUCount:       int32(diagnosticGPUCount),
		DiagnosticTimeoutSeconds: diagnosticTimeoutSeconds,
		ExtraTolerationKeys:      splitList(extraTolerationKeys),
		MinMetricValue:           minMetricValue,
		MaxConcurrentReconciles:  maxConcurrentReconciles,
	}).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "Failed to create controller", "controller", "nodehealth-reports")
		os.Exit(1)
	}

	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		setupLog.Error(err, "Failed to set up health check")
		os.Exit(1)
	}
	if err := mgr.AddReadyzCheck("readyz", healthz.Ping); err != nil {
		setupLog.Error(err, "Failed to set up ready check")
		os.Exit(1)
	}

	setupLog.Info("Starting nodehealth manager",
		"unhealthyConditions", unhealthyConditions,
		"maxUnhealthyPercent", maxUnhealthyPercent,
		"minDistinctTasks", minDistinctTasks)
	if err := mgr.Start(ctrl.SetupSignalHandler()); err != nil {
		setupLog.Error(err, "Failed to run nodehealth manager")
		os.Exit(1)
	}
}

func splitList(v string) []string {
	out := []string{}
	for part := range strings.SplitSeq(v, ",") {
		if p := strings.TrimSpace(part); p != "" {
			out = append(out, p)
		}
	}
	return out
}
