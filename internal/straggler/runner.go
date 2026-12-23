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

package straggler

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	nhv1alpha1 "github.com/scclabs/nodehealth/api/v1alpha1"
	"github.com/scclabs/nodehealth/internal/metrics"
	"github.com/scclabs/nodehealth/internal/nodehealth"
)

const (
	defaultEvalInterval      = 60 * time.Second
	defaultMaxReportsPerEval = 4
	defaultReportReason      = "SlowNode"
	reportWindowDuration     = 30 * time.Minute
	maxStragglerNodePrefix   = 32
)

// TelemetrySource abstracts Prometheus instant queries for unit testing.
type TelemetrySource interface {
	QueryByNode(
		ctx context.Context,
		promQL string,
		labelKeys []string,
		ipToNode map[string]string,
		agg AggMode,
	) (map[string]float64, error)
}

// QueryTemplates holds the PromQL queries used to fetch per-node runtime metrics.
type QueryTemplates struct {
	SMClockQuery         string
	IntraNodeSMSkewQuery string
	GPUUtilQuery         string
	TensorActiveQuery    string
	RDMABWQuery          string
	RDMAErrQuery         string
	DCGMNodeLbl          string
	RDMANodeLbl          string
}

// ValidatePromLabelName validates that label matches PromQL label syntax
// ([a-zA-Z_][a-zA-Z0-9_]*) so interpolated group-by clauses cannot break or
// inject PromQL expressions.
func ValidatePromLabelName(label string) error {
	s := strings.TrimSpace(label)
	if s == "" {
		return fmt.Errorf("prometheus label name must not be empty")
	}
	for i := range len(s) {
		c := s[i]
		isLetter := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_'
		isDigit := c >= '0' && c <= '9'
		if (i == 0 && !isLetter) || (i > 0 && !isLetter && !isDigit) {
			return fmt.Errorf("invalid prometheus label name %q: must match ^[a-zA-Z_][a-zA-Z0-9_]*$", label)
		}
	}
	return nil
}

// DefaultQueryTemplates returns default PromQL expressions matching standard
// NVIDIA DCGM Exporter and Prometheus Node Exporter deployments.
// SMClockQuery uses min-by-node so a single degraded GPU out of 8 is never
// masked by node-level averaging; IntraNodeSMSkewQuery restricts to active GPUs
// (>= 30% utilization with >= 2 active GPUs) so idle GPUs in P8 state on
// partially-allocated nodes never cause false positives; RDMAErrQuery aggregates
// standard Prometheus node_exporter IB and RoCEv2 error counters.
func DefaultQueryTemplates(dcgmNodeLabel, rdmaNodeLabel string) QueryTemplates {
	dcgmLbl := strings.TrimSpace(dcgmNodeLabel)
	if dcgmLbl == "" || ValidatePromLabelName(dcgmLbl) != nil {
		dcgmLbl = promDefaultNodeLabel
	}
	rdmaLbl := strings.TrimSpace(rdmaNodeLabel)
	if rdmaLbl == "" || ValidatePromLabelName(rdmaLbl) != nil {
		rdmaLbl = promDefaultRDMANodeLbl
	}
	return QueryTemplates{
		DCGMNodeLbl:  dcgmLbl,
		RDMANodeLbl:  rdmaLbl,
		SMClockQuery: fmt.Sprintf("min by (%s) (avg_over_time(DCGM_FI_DEV_SM_CLOCK[5m]))", dcgmLbl),
		IntraNodeSMSkewQuery: fmt.Sprintf(
			"(min by (%s) (avg_over_time(DCGM_FI_DEV_SM_CLOCK[5m]) and (avg_over_time(DCGM_FI_DEV_GPU_UTIL[5m]) >= 30)) / "+
				"clamp_min(max by (%s) (avg_over_time(DCGM_FI_DEV_SM_CLOCK[5m]) and (avg_over_time(DCGM_FI_DEV_GPU_UTIL[5m]) >= 30)), 1)) "+
				"and (count by (%s) (avg_over_time(DCGM_FI_DEV_GPU_UTIL[5m]) >= 30) >= 2)",
			dcgmLbl, dcgmLbl, dcgmLbl),
		GPUUtilQuery:      fmt.Sprintf("avg by (%s) (avg_over_time(DCGM_FI_DEV_GPU_UTIL[5m]))", dcgmLbl),
		TensorActiveQuery: fmt.Sprintf("avg by (%s) (avg_over_time(DCGM_FI_PROF_PIPE_TENSOR_ACTIVE[5m]))", dcgmLbl),
		RDMABWQuery: fmt.Sprintf(
			"sum by (%s) (rate(node_infiniband_port_data_transmitted_bytes_total[5m]) + rate(node_infiniband_port_data_received_bytes_total[5m]))",
			rdmaLbl),
		RDMAErrQuery: fmt.Sprintf(
			`sum by (%s) (rate({__name__=~"node_infiniband_(port_errors_received|port_discards_transmitted|symbol_error|link_downed|out_of_sequence_packets_received|packet_sequence_errors|rnr_nak_retry_packets_received)_total"}[5m]))`,
			rdmaLbl),
	}
}

// RunnerConfig configures the periodic straggler evaluation loop.
type RunnerConfig struct {
	EvalInterval      time.Duration
	DryRun            bool
	MaxReportsPerEval int
	ReportCooldown    time.Duration
	Group             GroupConfig
	Detector          DetectorConfig
	Queries           QueryTemplates
}

// Runner periodically evaluates active multi-node workloads against Prometheus
// telemetry and creates Suspected NodeReports for sustained straggler Nodes.
type Runner struct {
	Client    client.Client
	Telemetry TelemetrySource
	Config    RunnerConfig
	Now       func() time.Time

	detector *Detector
}

// NewRunner constructs a Runner ready to be added to a controller-runtime Manager.
func NewRunner(c client.Client, telemetry TelemetrySource, cfg RunnerConfig) *Runner {
	if cfg.EvalInterval <= 0 {
		cfg.EvalInterval = defaultEvalInterval
	}
	if cfg.MaxReportsPerEval <= 0 {
		cfg.MaxReportsPerEval = defaultMaxReportsPerEval
	}
	if cfg.Queries.SMClockQuery == "" {
		cfg.Queries = DefaultQueryTemplates(cfg.Queries.DCGMNodeLbl, cfg.Queries.RDMANodeLbl)
	}
	return &Runner{
		Client:    c,
		Telemetry: telemetry,
		Config:    cfg,
		detector:  NewDetector(cfg.Detector),
	}
}

// NeedLeaderElection ensures only the active leader evaluates and files NodeReports.
func (r *Runner) NeedLeaderElection() bool { return true }

// Start runs the periodic evaluation loop until ctx is canceled.
func (r *Runner) Start(ctx context.Context) error {
	logger := log.FromContext(ctx).WithName("straggler-runner")
	logger.Info("Starting straggler detector loop",
		"evalInterval", r.Config.EvalInterval,
		"dryRun", r.Config.DryRun,
		"minPeerNodes", r.Config.Detector.MinPeerNodes,
		"consecutiveBreaches", r.Config.Detector.ConsecutiveBreaches)

	r.RunOnce(ctx)

	ticker := time.NewTicker(r.Config.EvalInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			r.RunOnce(ctx)
		}
	}
}

// RunOnce executes one full evaluation cycle (exported for deterministic tests).
func (r *Runner) RunOnce(ctx context.Context) {
	logger := log.FromContext(ctx).WithName("straggler-runner")
	now := r.now()

	var nodeList corev1.NodeList
	if err := r.Client.List(ctx, &nodeList); err != nil {
		logger.Error(err, "Failed to list Nodes for straggler detection")
		metrics.StragglerEvaluationsTotal.WithLabelValues("list_error").Inc()
		return
	}
	var podList corev1.PodList
	if err := r.Client.List(ctx, &podList); err != nil {
		logger.Error(err, "Failed to list Pods for straggler detection")
		metrics.StragglerEvaluationsTotal.WithLabelValues("list_error").Inc()
		return
	}

	groups, ipToNode, nodeStates := BuildPeerGroups(podList.Items, nodeList.Items, r.Config.Group, now)
	activeNodes := CollectActiveWorkloadNodes(podList.Items, nodeStates, r.Config.Group, now)
	metrics.StragglerPeerGroupsActive.Set(float64(len(groups)))
	if len(groups) == 0 && len(activeNodes) == 0 {
		r.detector.Reset()
		metrics.StragglerEvaluationsTotal.WithLabelValues("skipped_small_group").Inc()
		return
	}

	telemetry, err := r.fetchTelemetry(ctx, ipToNode)
	if err != nil {
		logger.Error(err, "Failed to query Prometheus telemetry for straggler detection")
		metrics.StragglerEvaluationsTotal.WithLabelValues("prom_error").Inc()
		return
	}

	detections, summary := r.detector.EvaluateWithIntraNode(groups, activeNodes, telemetry)
	if len(groups) == 0 && len(activeNodes) > 0 && summary.Evaluated == 0 {
		summary.Evaluated = 1
	}
	recordEvalSummary(summary)
	if len(detections) == 0 {
		return
	}

	var reportList nhv1alpha1.NodeReportList
	if err := r.Client.List(ctx, &reportList); err != nil {
		logger.Error(err, "Failed to list existing NodeReports for straggler deduplication")
		return
	}
	activeReportNodes := make(map[string]struct{}, len(reportList.Items))
	for i := range reportList.Items {
		rep := &reportList.Items[i]
		if !rep.DeletionTimestamp.IsZero() || rep.Status.Phase.IsTerminal() {
			continue
		}
		if rep.Spec.Action == nhv1alpha1.ActionVerify || rep.Spec.Action == nhv1alpha1.ActionPatrol {
			continue
		}
		activeReportNodes[rep.Spec.NodeName] = struct{}{}
	}

	createdCount := 0
	reportedNodes := make(map[string]struct{}, len(detections))
	for _, det := range detections {
		if _, dupNode := reportedNodes[det.NodeName]; dupNode {
			continue
		}
		if _, active := activeReportNodes[det.NodeName]; active {
			metrics.StragglerDetectionsTotal.WithLabelValues(det.Dimension, "deduplicated").Inc()
			continue
		}
		if ns, ok := nodeStates[det.NodeName]; ok && r.Config.ReportCooldown > 0 && ns.HasCleared &&
			now.Sub(ns.LastCleared) < r.Config.ReportCooldown {
			metrics.StragglerDetectionsTotal.WithLabelValues(det.Dimension, "cooldown").Inc()
			continue
		}

		if r.Config.DryRun {
			metrics.StragglerDetectionsTotal.WithLabelValues(det.Dimension, "dry_run").Inc()
			logger.Info("Dry-run detected sustained straggler Node",
				"node", det.NodeName, "dimension", det.Dimension, "taskRef", det.TaskRef, "evidence", det.Evidence)
			reportedNodes[det.NodeName] = struct{}{}
			continue
		}

		if createdCount >= r.Config.MaxReportsPerEval {
			metrics.StragglerDetectionsTotal.WithLabelValues(det.Dimension, "rate_limited").Inc()
			continue
		}

		windowBucket := now.Unix() / int64(reportWindowDuration.Seconds())
		repName := StragglerReportName(det.NodeName, det.FailoverID, windowBucket)
		rep := &nhv1alpha1.NodeReport{
			Name: repName,
			Annotations: map[string]string{
				nodehealth.FailoverVictimAnnotation: det.FailoverID,
			},
			Spec: nhv1alpha1.NodeReportSpec{
				NodeName: det.NodeName,
				Severity: nhv1alpha1.SeveritySuspected,
				Action:   nhv1alpha1.ActionReport,
				Source:   nodehealth.StragglerDetectorReportSource,
				TaskRef:  det.TaskRef,
				Reason:   defaultReportReason,
				Evidence: det.Evidence,
			},
		}
		if err := r.Client.Create(ctx, rep); err != nil {
			if apierrors.IsAlreadyExists(err) {
				metrics.StragglerDetectionsTotal.WithLabelValues(det.Dimension, "deduplicated").Inc()
				reportedNodes[det.NodeName] = struct{}{}
				continue
			}
			logger.Error(err, "Failed to create straggler NodeReport",
				"node", det.NodeName, "report", repName, "dimension", det.Dimension)
			continue
		}
		createdCount++
		reportedNodes[det.NodeName] = struct{}{}
		metrics.StragglerDetectionsTotal.WithLabelValues(det.Dimension, "reported").Inc()
		logger.Info("Created suspected NodeReport for sustained straggler Node",
			"node", det.NodeName, "report", repName, "dimension", det.Dimension,
			"taskRef", det.TaskRef, "evidence", det.Evidence)
	}
}

func (r *Runner) fetchTelemetry(ctx context.Context, ipToNode map[string]string) (map[string]NodeTelemetry, error) {
	q := r.Config.Queries
	dcgmLabels := uniqueNonEmpty(q.DCGMNodeLbl, "Hostname", "node", "exported_node", "instance")
	rdmaLabels := uniqueNonEmpty(q.RDMANodeLbl, "node", "Hostname", "instance")

	smClocks, err := r.Telemetry.QueryByNode(ctx, q.SMClockQuery, dcgmLabels, ipToNode, AggMin)
	if err != nil {
		return nil, fmt.Errorf("query SM clock: %w", err)
	}
	gpuUtils, err := r.Telemetry.QueryByNode(ctx, q.GPUUtilQuery, dcgmLabels, ipToNode, AggAvg)
	if err != nil {
		return nil, fmt.Errorf("query GPU util: %w", err)
	}

	// Best-effort queries so clusters without profiling/RDMA exporters still get core SM/GPU straggler detection.
	logger := log.FromContext(ctx)
	var intraSkew map[string]float64
	if strings.TrimSpace(q.IntraNodeSMSkewQuery) != "" {
		var qErr error
		intraSkew, qErr = r.Telemetry.QueryByNode(ctx, q.IntraNodeSMSkewQuery, dcgmLabels, ipToNode, AggMin)
		if qErr != nil {
			if ctx.Err() != nil {
				return nil, fmt.Errorf("query intra-node SM skew: %w", qErr)
			}
			logger.V(1).Info("Best-effort Prometheus query failed", "query", "intra_node_sm_skew", "error", qErr.Error())
		}
	}
	var tensorActive map[string]float64
	if strings.TrimSpace(q.TensorActiveQuery) != "" {
		var qErr error
		tensorActive, qErr = r.Telemetry.QueryByNode(ctx, q.TensorActiveQuery, dcgmLabels, ipToNode, AggAvg)
		if qErr != nil {
			if ctx.Err() != nil {
				return nil, fmt.Errorf("query tensor active: %w", qErr)
			}
			logger.V(1).Info("Best-effort Prometheus query failed", "query", "tensor_active", "error", qErr.Error())
		}
	}
	rdmaBW, bwErr := r.Telemetry.QueryByNode(ctx, q.RDMABWQuery, rdmaLabels, ipToNode, AggSum)
	if bwErr != nil {
		if ctx.Err() != nil {
			return nil, fmt.Errorf("query RDMA bandwidth: %w", bwErr)
		}
		logger.V(1).Info("Best-effort Prometheus query failed", "query", "rdma_bw", "error", bwErr.Error())
	}
	rdmaErr, rErr := r.Telemetry.QueryByNode(ctx, q.RDMAErrQuery, rdmaLabels, ipToNode, AggSum)
	if rErr != nil {
		if ctx.Err() != nil {
			return nil, fmt.Errorf("query RDMA errors: %w", rErr)
		}
		logger.V(1).Info("Best-effort Prometheus query failed", "query", "rdma_err", "error", rErr.Error())
	}

	out := make(map[string]NodeTelemetry, max(len(smClocks), len(gpuUtils)))
	for n, v := range smClocks {
		t := out[n]
		t.SMClockMHz = v
		t.HasSMClock = true
		out[n] = t
	}
	for n, v := range intraSkew {
		t := out[n]
		t.IntraNodeSMRatio = v
		t.HasIntraNodeSMRatio = true
		out[n] = t
	}
	for n, v := range gpuUtils {
		t := out[n]
		t.GPUUtilPct = v
		t.HasGPUUtil = true
		out[n] = t
	}
	for n, v := range tensorActive {
		t := out[n]
		t.TensorActive = v
		t.HasTensorActive = true
		out[n] = t
	}
	for n, v := range rdmaBW {
		t := out[n]
		t.RDMABytesPerSec = v
		t.HasRDMABW = true
		out[n] = t
	}
	for n, v := range rdmaErr {
		t := out[n]
		t.RDMAErrorsPerSec = v
		t.HasRDMAErr = true
		out[n] = t
	}
	return out, nil
}

func recordEvalSummary(s EvalSummary) {
	if s.Evaluated > 0 {
		metrics.StragglerEvaluationsTotal.WithLabelValues("ok").Add(float64(s.Evaluated))
	}
	if s.SkippedSmall > 0 {
		metrics.StragglerEvaluationsTotal.WithLabelValues("skipped_small_group").Add(float64(s.SkippedSmall))
	}
	if s.SkippedLowUtil > 0 {
		metrics.StragglerEvaluationsTotal.WithLabelValues("skipped_low_util").Add(float64(s.SkippedLowUtil))
	}
	if s.SkippedMajority > 0 {
		metrics.StragglerEvaluationsTotal.WithLabelValues("skipped_majority").Add(float64(s.SkippedMajority))
	}
}

func (r *Runner) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

func uniqueNonEmpty(vals ...string) []string {
	out := make([]string, 0, len(vals))
	seen := make(map[string]struct{}, len(vals))
	for _, raw := range vals {
		s := strings.TrimSpace(raw)
		if s == "" {
			continue
		}
		if _, dup := seen[s]; dup {
			continue
		}
		seen[s] = struct{}{}
		out = append(out, s)
	}
	return out
}

// StragglerReportName returns a deterministic <=63 char DNS-1123 NodeReport name
// scoped to nodeName, failoverID, and windowBucket.
func StragglerReportName(nodeName, failoverID string, windowBucket int64) string {
	var b strings.Builder
	b.Grow(min(len(nodeName), maxStragglerNodePrefix))
	for i := range len(nodeName) {
		if b.Len() >= maxStragglerNodePrefix {
			break
		}
		c := nodeName[i]
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		if (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '-' {
			b.WriteByte(c)
		} else {
			b.WriteByte('-')
		}
	}
	prefix := strings.Trim(b.String(), "-")
	if prefix == "" {
		prefix = "node"
	}
	rawKey := nodeName + "/" + failoverID + "/" + strconv.FormatInt(windowBucket, 10)
	sum := sha256.Sum256([]byte(rawKey))
	return "straggler-" + prefix + "-" + hex.EncodeToString(sum[:])[:12]
}
