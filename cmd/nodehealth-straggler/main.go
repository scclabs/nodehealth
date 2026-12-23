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

// Command nodehealth-straggler runs the optional peer-group runtime slow-node
// detector that queries Prometheus/VictoriaMetrics telemetry and files
// Suspected NodeReports for sustained straggler Nodes.
package main

import (
	"crypto/tls"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	_ "k8s.io/client-go/plugin/pkg/client/auth"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"
	"sigs.k8s.io/controller-runtime/pkg/metrics/filters"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	nhv1alpha1 "github.com/scclabs/nodehealth/api/v1alpha1"
	"github.com/scclabs/nodehealth/internal/metrics"
	"github.com/scclabs/nodehealth/internal/nodehealth"
	"github.com/scclabs/nodehealth/internal/notify"
	"github.com/scclabs/nodehealth/internal/straggler"
	"github.com/scclabs/nodehealth/internal/version"
)

var (
	scheme   = runtime.NewScheme()
	setupLog = ctrl.Log.WithName("straggler-setup")
)

func init() {
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(nhv1alpha1.AddToScheme(scheme))
}

type stragglerConfig struct {
	showVersion          bool
	metricsAddr          string
	secureMetrics        bool
	probeAddr            string
	enableLeaderElection bool
	leaderElectionID     string
	dryRun               bool
	promURL              string
	promTimeout          time.Duration
	promCAFile           string
	promBearerTokenFile  string
	promInsecureTLS      bool
	promNodeLabel        string
	promRDMANodeLabel    string
	evalInterval         time.Duration
	minPeerNodes         int
	minWorkloadAge       time.Duration
	minPeerMedianGPUUtil float64
	consecutiveBreaches  int
	maxReportsPerEval    int
	reportCooldown       time.Duration
	smClockRatio         float64
	intraNodeSMSkewRatio float64
	rdmaBWRatio          float64
	rdmaMinPeerGbps      float64
	rdmaErrPerSec        float64
	gpuUtilRatio         float64
	gpuUtilMinPeerPct    float64
	tensorActiveRatio    float64
	tensorActiveMinPeer  float64
	madZScore            float64
	targetResources      string
	stableOwnerLabels    string
	roleLabels           string
	gpuModelLabel        string
	unhealthyTaintKey    string
	suspectedTaintKey    string
	allowControlPlane    bool
}

func registerStragglerFlags(fs *flag.FlagSet, cfg *stragglerConfig) {
	fs.BoolVar(&cfg.showVersion, "version", false, "Print version information and exit.")
	fs.StringVar(&cfg.metricsAddr, "metrics-bind-address", ":8080", "Address the metrics endpoint binds to.")
	fs.BoolVar(&cfg.secureMetrics, "metrics-secure", false, "Serve metrics over HTTPS with authn/authz.")
	fs.StringVar(&cfg.probeAddr, "health-probe-bind-address", ":8081", "Health probe bind address.")
	fs.BoolVar(&cfg.enableLeaderElection, "leader-elect", true, "Enable leader election.")
	fs.StringVar(&cfg.leaderElectionID, "leader-election-id", "nodehealth-straggler.scclabs.dev",
		"Leader election lock identifier.")
	fs.BoolVar(&cfg.dryRun, "dry-run", true,
		"Evaluate stragglers and emit metrics/logs without creating NodeReports.")
	fs.StringVar(&cfg.promURL, "prometheus-url", "",
		"Prometheus/VictoriaMetrics base URL (e.g. http://vmsingle.mon.svc:8428).")
	fs.DurationVar(&cfg.promTimeout, "prometheus-timeout", 15*time.Second, "HTTP timeout for Prometheus queries.")
	fs.StringVar(&cfg.promCAFile, "prometheus-ca-file", "", "Optional CA certificate file for Prometheus TLS.")
	fs.StringVar(&cfg.promBearerTokenFile, "prometheus-bearer-token-file", "",
		"Optional file containing a bearer token for Prometheus requests.")
	fs.BoolVar(&cfg.promInsecureTLS, "prometheus-insecure-skip-verify", false,
		"Skip TLS certificate verification when querying Prometheus.")
	fs.StringVar(&cfg.promNodeLabel, "prom-node-label", "Hostname",
		"Primary Prometheus label key identifying node names on DCGM metrics.")
	fs.StringVar(&cfg.promRDMANodeLabel, "prom-rdma-node-label", "instance",
		"Primary Prometheus label key identifying nodes/IPs on RDMA metrics.")
	fs.DurationVar(&cfg.evalInterval, "eval-interval", 60*time.Second, "Interval between straggler evaluations.")
	fs.IntVar(&cfg.minPeerNodes, "min-peer-nodes", 4, "Minimum active peer nodes in a workload role.")
	fs.DurationVar(&cfg.minWorkloadAge, "min-workload-age", 10*time.Minute,
		"Minimum Pod age before including it in peer comparisons.")
	fs.Float64Var(&cfg.minPeerMedianGPUUtil, "min-peer-median-gpu-util", 30,
		"Skip evaluation when group median GPU utilization (%) is below this threshold.")
	fs.IntVar(&cfg.consecutiveBreaches, "consecutive-breaches", 5,
		"Consecutive evaluation cycles a node must remain an outlier before filing a NodeReport.")
	fs.IntVar(&cfg.maxReportsPerEval, "max-reports-per-eval", 4,
		"Maximum Suspected NodeReports created in a single evaluation cycle.")
	fs.DurationVar(&cfg.reportCooldown, "report-cooldown", 30*time.Minute,
		"Minimum time after a node's last-cleared-at before filing another straggler NodeReport.")
	fs.Float64Var(&cfg.smClockRatio, "sm-clock-ratio", 0.80,
		"Flag node when minimum GPU SM clock drops below this fraction of peer median.")
	fs.Float64Var(&cfg.intraNodeSMSkewRatio, "intra-node-sm-skew-ratio", 0.80,
		"Flag loaded node when its slowest-to-fastest GPU SM clock ratio drops below this threshold.")
	fs.Float64Var(&cfg.rdmaBWRatio, "rdma-bw-ratio", 0.60,
		"Flag node when RDMA bandwidth drops below this fraction of peer median.")
	fs.Float64Var(&cfg.rdmaMinPeerGbps, "rdma-min-peer-gbps", 10,
		"Minimum peer median RDMA throughput (Gbps) required before flagging RDMA bandwidth outliers.")
	fs.Float64Var(&cfg.rdmaErrPerSec, "rdma-err-per-sec", 20,
		"Minimum RDMA error rate (/s) to flag localized RDMA error outliers.")
	fs.Float64Var(&cfg.gpuUtilRatio, "gpu-util-ratio", 0.50,
		"Flag node when GPU utilization drops below this fraction of busy peer median.")
	fs.Float64Var(&cfg.gpuUtilMinPeerPct, "gpu-util-min-peer-pct", 70,
		"Minimum peer median GPU utilization (%) required before flagging utilization stalls.")
	fs.Float64Var(&cfg.tensorActiveRatio, "tensor-active-ratio", 0.50,
		"Flag node when tensor-core activity drops below this fraction of busy peer median.")
	fs.Float64Var(&cfg.tensorActiveMinPeer, "tensor-active-min-peer", 0.20,
		"Minimum peer median tensor-core active ratio (0-1) required before flagging tensor starvation.")
	fs.Float64Var(&cfg.madZScore, "mad-z-score", 3.5, "Minimum robust MAD Z-score to flag an outlier.")
	fs.StringVar(&cfg.targetResources, "target-resources",
		strings.Join(nodehealth.DefaultFailoverTargetResources(), ","),
		"Comma-separated accelerator resource names tracked on workload Pods.")
	fs.StringVar(&cfg.stableOwnerLabels, "stable-owner-labels",
		strings.Join(nodehealth.DefaultFailoverStableOwnerLabelKeys(), ","),
		"Comma-separated Pod label keys used to group peers by workload identity.")
	fs.StringVar(&cfg.roleLabels, "role-labels",
		strings.Join(straggler.DefaultRoleLabelKeys(), ","),
		"Comma-separated Pod label keys separating heterogeneous roles within a workload.")
	fs.StringVar(&cfg.gpuModelLabel, "gpu-model-label", "nvidia.com/gpu.product",
		"Node label key separating heterogeneous GPU models.")
	fs.StringVar(&cfg.unhealthyTaintKey, "unhealthy-taint-key", nodehealth.DefaultUnhealthyTaintKey,
		"Unhealthy taint key skipped during peer-group evaluation.")
	fs.StringVar(&cfg.suspectedTaintKey, "suspected-taint-key", nodehealth.DefaultSuspectedTaintKey,
		"Suspected taint key skipped during peer-group evaluation.")
	fs.BoolVar(&cfg.allowControlPlane, "allow-control-plane", false,
		"Allow evaluating control-plane nodes.")
}

func splitCSV(v string) []string {
	var out []string
	for part := range strings.SplitSeq(v, ",") {
		if t := strings.TrimSpace(part); t != "" {
			out = append(out, t)
		}
	}
	return out
}

func main() {
	var cfg stragglerConfig
	registerStragglerFlags(flag.CommandLine, &cfg)
	opts := zap.Options{Development: false}
	opts.BindFlags(flag.CommandLine)
	flag.Parse()
	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&opts)))

	if cfg.showVersion {
		fmt.Println(version.String())
		return
	}

	if err := straggler.ValidatePromLabelName(cfg.promNodeLabel); err != nil {
		setupLog.Error(err, "Invalid prom-node-label flag")
		os.Exit(1)
	}
	if err := straggler.ValidatePromLabelName(cfg.promRDMANodeLabel); err != nil {
		setupLog.Error(err, "Invalid prom-rdma-node-label flag")
		os.Exit(1)
	}

	promClient, err := straggler.NewPromClient(straggler.PromClientConfig{
		BaseURL:            cfg.promURL,
		Timeout:            cfg.promTimeout,
		CAFile:             cfg.promCAFile,
		BearerTokenFile:    cfg.promBearerTokenFile,
		InsecureSkipVerify: cfg.promInsecureTLS,
	})
	if err != nil {
		setupLog.Error(err, "Invalid Prometheus configuration")
		os.Exit(1)
	}

	targetRes := splitCSV(cfg.targetResources)
	stableLabels := splitCSV(cfg.stableOwnerLabels)
	roleLabels := splitCSV(cfg.roleLabels)

	metricsOpts := metricsserver.Options{
		BindAddress:   cfg.metricsAddr,
		SecureServing: cfg.secureMetrics,
		TLSOpts: []func(*tls.Config){
			func(c *tls.Config) { c.MinVersion = tls.VersionTLS12 },
		},
	}
	if cfg.secureMetrics {
		metricsOpts.FilterProvider = filters.WithAuthenticationAndAuthorization
	}

	mgr, err := ctrl.NewManager(ctrl.GetConfigOrDie(), ctrl.Options{
		Scheme:                        scheme,
		Metrics:                       metricsOpts,
		HealthProbeBindAddress:        cfg.probeAddr,
		LeaderElection:                cfg.enableLeaderElection,
		LeaderElectionID:              cfg.leaderElectionID,
		LeaderElectionReleaseOnCancel: true,
		Client: client.Options{
			Cache: &client.CacheOptions{
				// Disable informer caching for NodeReport: preserves least-privilege
				// RBAC (no cluster-wide NodeReport watch required) and ensures live
				// deduplication without caching all cluster NodeReports in memory.
				DisableFor: []client.Object{&nhv1alpha1.NodeReport{}},
			},
		},
		Cache: cache.Options{
			DefaultTransform: nodehealth.TransformStripHeavyMetadata,
			ByObject: map[client.Object]cache.ByObject{
				&corev1.Node{}: {
					Transform: straggler.NewStragglerNodeTransform(),
				},
				&corev1.Pod{}: {
					Transform: straggler.NewStragglerPodTransform(stableLabels, roleLabels, targetRes),
				},
			},
		},
	})
	if err != nil {
		setupLog.Error(err, "Failed to start straggler manager")
		os.Exit(1)
	}

	metrics.RegisterStraggler(ctrlmetrics.Registry)

	runner := straggler.NewRunner(mgr.GetClient(), promClient, straggler.RunnerConfig{
		EvalInterval:      cfg.evalInterval,
		DryRun:            cfg.dryRun,
		MaxReportsPerEval: cfg.maxReportsPerEval,
		ReportCooldown:    cfg.reportCooldown,
		Group: straggler.GroupConfig{
			TargetResources:      targetRes,
			StableOwnerLabelKeys: stableLabels,
			RoleLabelKeys:        roleLabels,
			GPUModelLabel:        cfg.gpuModelLabel,
			UnhealthyTaintKey:    cfg.unhealthyTaintKey,
			SuspectedTaintKey:    cfg.suspectedTaintKey,
			AllowControlPlane:    cfg.allowControlPlane,
			MinWorkloadAge:       cfg.minWorkloadAge,
			MinPeerNodes:         cfg.minPeerNodes,
		},
		Detector: straggler.DetectorConfig{
			MinPeerNodes:         cfg.minPeerNodes,
			MinPeerMedianGPUUtil: cfg.minPeerMedianGPUUtil,
			ConsecutiveBreaches:  cfg.consecutiveBreaches,
			SMClockRatio:         cfg.smClockRatio,
			IntraNodeSMSkewRatio: cfg.intraNodeSMSkewRatio,
			RDMABWRatio:          cfg.rdmaBWRatio,
			RDMAMinPeerGbps:      cfg.rdmaMinPeerGbps,
			RDMAErrPerSec:        cfg.rdmaErrPerSec,
			GPUUtilRatio:         cfg.gpuUtilRatio,
			GPUUtilMinPeerPct:    cfg.gpuUtilMinPeerPct,
			TensorActiveRatio:    cfg.tensorActiveRatio,
			TensorActiveMinPeer:  cfg.tensorActiveMinPeer,
			MADZScore:            cfg.madZScore,
		},
		Queries: straggler.DefaultQueryTemplates(cfg.promNodeLabel, cfg.promRDMANodeLabel),
	})
	if err := mgr.Add(runner); err != nil {
		setupLog.Error(err, "Failed to register straggler runner")
		os.Exit(1)
	}
	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		setupLog.Error(err, "Failed to set up healthz check")
		os.Exit(1)
	}
	if err := mgr.AddReadyzCheck("readyz", healthz.Ping); err != nil {
		setupLog.Error(err, "Failed to set up readyz check")
		os.Exit(1)
	}

	setupLog.Info("Starting nodehealth-straggler",
		"version", version.Version,
		"commit", version.Commit,
		"prometheusURL", notify.SanitizeURLForLog(cfg.promURL),
		"dryRun", cfg.dryRun,
		"evalInterval", cfg.evalInterval)
	if err := mgr.Start(ctrl.SetupSignalHandler()); err != nil {
		setupLog.Error(err, "Failed to run nodehealth-straggler")
		os.Exit(1)
	}
}
