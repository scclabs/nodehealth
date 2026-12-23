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
	"fmt"
	"math"
	"slices"
	"strings"
)

const (
	// DimSMClock identifies sustained GPU SM clock degradation relative to peers.
	DimSMClock = "sm_clock"
	// DimRDMABW identifies sustained RDMA throughput degradation relative to peers.
	DimRDMABW = "rdma_bw"
	// DimRDMAErr identifies localized RDMA error-rate surge relative to peers.
	DimRDMAErr = "rdma_err"
	// DimGPUUtil identifies sustained GPU utilization stall relative to busy peers.
	DimGPUUtil = "gpu_util"
	// DimIntraNodeSMSkew identifies a single degraded GPU lagging behind sibling GPUs on the same Node.
	DimIntraNodeSMSkew = "intra_node_sm_skew"
	// DimTensorActive identifies sustained tensor-core compute starvation relative to peers
	// (catches NCCL spin-wait / hang where GPU_UTIL stays 100% while tensor active drops).
	DimTensorActive = "tensor_active"

	madScaleConstant      = 0.6745
	madMinRelativeFloor   = 0.02
	maxOutliersPerGroup   = 4
	rdmaErrPeerMultiplier = 10.0
	rdmaErrMaxPeerMedian  = 1.0
	maxValidSkewRatio     = 1.05
)

// ActiveWorkloadNode identifies one eligible GPU Node running a mature workload
// (used for single-node/small-workload intra-node GPU skew detection).
type ActiveWorkloadNode struct {
	NodeName   string
	TaskRef    string
	FailoverID string
}

// NodeTelemetry holds one evaluation cycle's aggregated runtime telemetry for a Node.
type NodeTelemetry struct {
	SMClockMHz          float64
	HasSMClock          bool
	IntraNodeSMRatio    float64
	HasIntraNodeSMRatio bool
	GPUUtilPct          float64
	HasGPUUtil          bool
	TensorActive        float64
	HasTensorActive     bool
	RDMABytesPerSec     float64
	HasRDMABW           bool
	RDMAErrorsPerSec    float64
	HasRDMAErr          bool
}

// DetectorConfig tunes the peer-group outlier thresholds and anti-flapping windows.
type DetectorConfig struct {
	MinPeerNodes         int
	MinPeerMedianGPUUtil float64
	ConsecutiveBreaches  int
	SMClockRatio         float64
	IntraNodeSMSkewRatio float64
	RDMABWRatio          float64
	RDMAMinPeerGbps      float64
	RDMAErrPerSec        float64
	GPUUtilRatio         float64
	GPUUtilMinPeerPct    float64
	TensorActiveRatio    float64
	TensorActiveMinPeer  float64
	MADZScore            float64
}

// DefaultDetectorConfig returns conservative production defaults.
func DefaultDetectorConfig() DetectorConfig {
	return DetectorConfig{
		MinPeerNodes:         4,
		MinPeerMedianGPUUtil: 30,
		ConsecutiveBreaches:  5,
		SMClockRatio:         0.80,
		IntraNodeSMSkewRatio: 0.80,
		RDMABWRatio:          0.60,
		RDMAMinPeerGbps:      10,
		RDMAErrPerSec:        20,
		GPUUtilRatio:         0.50,
		GPUUtilMinPeerPct:    70,
		TensorActiveRatio:    0.50,
		TensorActiveMinPeer:  0.20,
		MADZScore:            3.5,
	}
}

// Detection represents one confirmed sustained straggler node finding.
type Detection struct {
	NodeName   string
	Dimension  string
	TaskRef    string
	FailoverID string
	Evidence   string
}

// EvalSummary summarizes group evaluation outcomes for Prometheus observability.
type EvalSummary struct {
	Evaluated        int
	SkippedSmall     int
	SkippedLowUtil   int
	SkippedMajority  int
	ActivePeerGroups int
}

type breachKey struct {
	node       string
	failoverID string
	dimension  string
}

type nodeBreach struct {
	node      string
	dimension string
	evidence  string
}

// Detector maintains bounded consecutive-breach streaks across evaluation ticks.
type Detector struct {
	cfg     DetectorConfig
	streaks map[breachKey]int
}

// NewDetector constructs a Detector with normalized config defaults.
func NewDetector(cfg DetectorConfig) *Detector {
	def := DefaultDetectorConfig()
	if cfg.MinPeerNodes <= 0 {
		cfg.MinPeerNodes = def.MinPeerNodes
	}
	if cfg.ConsecutiveBreaches <= 0 {
		cfg.ConsecutiveBreaches = def.ConsecutiveBreaches
	}
	if cfg.SMClockRatio <= 0 {
		cfg.SMClockRatio = def.SMClockRatio
	}
	// Preserve explicit 0 so --intra-node-sm-skew-ratio=0 disables intra-node skew detection.
	if cfg.IntraNodeSMSkewRatio < 0 {
		cfg.IntraNodeSMSkewRatio = def.IntraNodeSMSkewRatio
	}
	if cfg.RDMABWRatio <= 0 {
		cfg.RDMABWRatio = def.RDMABWRatio
	}
	if cfg.RDMAMinPeerGbps <= 0 {
		cfg.RDMAMinPeerGbps = def.RDMAMinPeerGbps
	}
	if cfg.RDMAErrPerSec <= 0 {
		cfg.RDMAErrPerSec = def.RDMAErrPerSec
	}
	if cfg.GPUUtilRatio <= 0 {
		cfg.GPUUtilRatio = def.GPUUtilRatio
	}
	if cfg.GPUUtilMinPeerPct <= 0 {
		cfg.GPUUtilMinPeerPct = def.GPUUtilMinPeerPct
	}
	if cfg.TensorActiveRatio <= 0 {
		cfg.TensorActiveRatio = def.TensorActiveRatio
	}
	if cfg.TensorActiveMinPeer <= 0 {
		cfg.TensorActiveMinPeer = def.TensorActiveMinPeer
	}
	if cfg.MADZScore <= 0 {
		cfg.MADZScore = def.MADZScore
	}
	return &Detector{
		cfg:     cfg,
		streaks: make(map[breachKey]int),
	}
}

// Reset clears all tracked consecutive breach streaks (e.g. when no active
// multi-node peer groups remain).
func (d *Detector) Reset() {
	clear(d.streaks)
}

// Evaluate runs one peer-group comparison cycle, updates consecutive breach
// streaks (pruning stale entries to guarantee bounded memory), and returns
// detections that have persisted for ConsecutiveBreaches consecutive cycles.
func (d *Detector) Evaluate(groups []PeerGroup, telemetry map[string]NodeTelemetry) ([]Detection, EvalSummary) {
	return d.EvaluateWithIntraNode(groups, nil, telemetry)
}

// EvaluateWithIntraNode evaluates both multi-node peer groups and per-node
// intra-node GPU SM clock skew across all active GPU workloads (including
// 1-3 node inference/fine-tuning jobs).
func (d *Detector) EvaluateWithIntraNode(
	groups []PeerGroup,
	activeNodes []ActiveWorkloadNode,
	telemetry map[string]NodeTelemetry,
) ([]Detection, EvalSummary) {
	summary := EvalSummary{ActivePeerGroups: len(groups)}
	nextStreaks := make(map[breachKey]int, len(d.streaks))
	var detections []Detection

	for _, g := range groups {
		if len(g.Nodes) < d.cfg.MinPeerNodes {
			summary.SkippedSmall++
			continue
		}

		// Gate 1: Skip idle / checkpoint / eval windows when group median GPU util is low.
		if d.cfg.MinPeerMedianGPUUtil > 0 {
			utilVals := collectField(g.Nodes, telemetry, func(t NodeTelemetry) (float64, bool) {
				return t.GPUUtilPct, t.HasGPUUtil
			})
			if len(utilVals) >= d.cfg.MinPeerNodes && median(utilVals) < d.cfg.MinPeerMedianGPUUtil {
				summary.SkippedLowUtil++
				continue
			}
		}

		breaches := d.evaluateGroup(g, telemetry)
		flaggedNodes := uniqueBreachNodes(breaches)
		maxAllowed := min(max(1, len(g.Nodes)/4), maxOutliersPerGroup)
		if len(flaggedNodes) > maxAllowed {
			summary.SkippedMajority++
			continue
		}

		summary.Evaluated++
		for _, b := range breaches {
			bk := breachKey{
				node:       b.node,
				failoverID: g.Key.FailoverID,
				dimension:  b.dimension,
			}
			streak := d.streaks[bk] + 1
			nextStreaks[bk] = streak
			if streak >= d.cfg.ConsecutiveBreaches {
				detections = append(detections, Detection{
					NodeName:   b.node,
					Dimension:  b.dimension,
					TaskRef:    g.TaskRef,
					FailoverID: g.Key.FailoverID,
					Evidence:   fmt.Sprintf("%s peers=%d streaks=%d", b.evidence, len(g.Nodes), streak),
				})
			}
		}
	}

	if d.cfg.IntraNodeSMSkewRatio > 0 && len(activeNodes) > 0 {
		for _, an := range activeNodes {
			t, ok := telemetry[an.NodeName]
			if !ok || !t.HasIntraNodeSMRatio || math.IsNaN(t.IntraNodeSMRatio) || math.IsInf(t.IntraNodeSMRatio, 0) {
				continue
			}
			if t.IntraNodeSMRatio <= 0 || t.IntraNodeSMRatio > maxValidSkewRatio {
				continue
			}
			if d.cfg.MinPeerMedianGPUUtil > 0 && (!t.HasGPUUtil || t.GPUUtilPct < d.cfg.MinPeerMedianGPUUtil) {
				continue
			}
			if t.IntraNodeSMRatio >= d.cfg.IntraNodeSMSkewRatio {
				continue
			}
			// Key intra-node hardware SM skew per Node (independent of Pod FailoverID)
			// so multi-pod nodes never lose their consecutive streak across ticks.
			bk := breachKey{
				node:      an.NodeName,
				dimension: DimIntraNodeSMSkew,
			}
			streak := d.streaks[bk] + 1
			nextStreaks[bk] = streak
			if streak >= d.cfg.ConsecutiveBreaches {
				detections = append(detections, Detection{
					NodeName:   an.NodeName,
					Dimension:  DimIntraNodeSMSkew,
					TaskRef:    an.TaskRef,
					FailoverID: an.FailoverID,
					Evidence: fmt.Sprintf("dimension=%s min_to_max_ratio=%.2f threshold=%.2f streaks=%d",
						DimIntraNodeSMSkew, t.IntraNodeSMRatio, d.cfg.IntraNodeSMSkewRatio, streak),
				})
			}
		}
	}

	d.streaks = nextStreaks
	slices.SortFunc(detections, func(a, b Detection) int {
		if a.NodeName != b.NodeName {
			return strings.Compare(a.NodeName, b.NodeName)
		}
		return strings.Compare(a.Dimension, b.Dimension)
	})
	return detections, summary
}

func (d *Detector) evaluateGroup(g PeerGroup, telemetry map[string]NodeTelemetry) []nodeBreach {
	var out []nodeBreach

	// 1. SM Clock relative drop.
	out = append(out, d.evalLowerTail(
		g.Nodes, telemetry, DimSMClock, "MHz",
		d.cfg.SMClockRatio, 1.0,
		func(t NodeTelemetry) (float64, bool) { return t.SMClockMHz, t.HasSMClock },
	)...)

	// 2. RDMA throughput relative drop (only when peers are actively communicating).
	out = append(out, d.evalLowerTail(
		g.Nodes, telemetry, DimRDMABW, "Gbps",
		d.cfg.RDMABWRatio, d.cfg.RDMAMinPeerGbps,
		func(t NodeTelemetry) (float64, bool) {
			if !t.HasRDMABW {
				return 0, false
			}
			return t.RDMABytesPerSec / bytesPerSecondToGbpsDiv, true
		},
	)...)

	// 3. GPU utilization stall (only when peers are heavily utilized).
	out = append(out, d.evalLowerTail(
		g.Nodes, telemetry, DimGPUUtil, "pct",
		d.cfg.GPUUtilRatio, d.cfg.GPUUtilMinPeerPct,
		func(t NodeTelemetry) (float64, bool) { return t.GPUUtilPct, t.HasGPUUtil },
	)...)

	// 4. Tensor-core active ratio relative drop (detects spin-wait hangs despite 100% GPU util).
	out = append(out, d.evalLowerTail(
		g.Nodes, telemetry, DimTensorActive, "",
		d.cfg.TensorActiveRatio, d.cfg.TensorActiveMinPeer,
		func(t NodeTelemetry) (float64, bool) { return t.TensorActive, t.HasTensorActive },
	)...)

	// 5. Localized RDMA error-rate surge.
	out = append(out, d.evalRDMAErrorSurge(g.Nodes, telemetry)...)
	return out
}

func (d *Detector) evalLowerTail(
	nodes []string,
	telemetry map[string]NodeTelemetry,
	dim, unit string,
	maxRatio, minMedian float64,
	extract func(NodeTelemetry) (float64, bool),
) []nodeBreach {
	type sample struct {
		node string
		val  float64
	}
	samples := make([]sample, 0, len(nodes))
	vals := make([]float64, 0, len(nodes))
	for _, n := range nodes {
		t, ok := telemetry[n]
		if !ok {
			continue
		}
		v, has := extract(t)
		if !has || math.IsNaN(v) || math.IsInf(v, 0) {
			continue
		}
		samples = append(samples, sample{node: n, val: v})
		vals = append(vals, v)
	}
	if len(samples) < d.cfg.MinPeerNodes {
		return nil
	}

	med := median(vals)
	if med < minMedian || med <= 0 {
		return nil
	}
	madVal := mad(vals, med)
	denom := max(madVal, madMinRelativeFloor*med)

	var breaches []nodeBreach
	for _, s := range samples {
		ratio := s.val / med
		if ratio >= maxRatio {
			continue
		}
		z := madScaleConstant * (med - s.val) / denom
		if z < d.cfg.MADZScore {
			continue
		}
		breaches = append(breaches, nodeBreach{
			node:      s.node,
			dimension: dim,
			evidence: fmt.Sprintf("dimension=%s node=%.1f%s peer_median=%.1f%s ratio=%.2f mad_z=%.1f",
				dim, s.val, unit, med, unit, ratio, z),
		})
	}
	return breaches
}

func (d *Detector) evalRDMAErrorSurge(nodes []string, telemetry map[string]NodeTelemetry) []nodeBreach {
	type sample struct {
		node string
		val  float64
	}
	samples := make([]sample, 0, len(nodes))
	vals := make([]float64, 0, len(nodes))
	for _, n := range nodes {
		t, ok := telemetry[n]
		if !ok || !t.HasRDMAErr || math.IsNaN(t.RDMAErrorsPerSec) || math.IsInf(t.RDMAErrorsPerSec, 0) {
			continue
		}
		samples = append(samples, sample{node: n, val: t.RDMAErrorsPerSec})
		vals = append(vals, t.RDMAErrorsPerSec)
	}
	if len(samples) < d.cfg.MinPeerNodes {
		return nil
	}
	med := median(vals)
	if med > rdmaErrMaxPeerMedian {
		return nil
	}
	var breaches []nodeBreach
	for _, s := range samples {
		if s.val < d.cfg.RDMAErrPerSec || (med > 0 && s.val <= rdmaErrPeerMultiplier*med) {
			continue
		}
		breaches = append(breaches, nodeBreach{
			node:      s.node,
			dimension: DimRDMAErr,
			evidence: fmt.Sprintf("dimension=%s node=%.1f/s peer_median=%.1f/s",
				DimRDMAErr, s.val, med),
		})
	}
	return breaches
}

func collectField(
	nodes []string,
	telemetry map[string]NodeTelemetry,
	extract func(NodeTelemetry) (float64, bool),
) []float64 {
	vals := make([]float64, 0, len(nodes))
	for _, n := range nodes {
		t, ok := telemetry[n]
		if !ok {
			continue
		}
		if v, has := extract(t); has && !math.IsNaN(v) && !math.IsInf(v, 0) {
			vals = append(vals, v)
		}
	}
	return vals
}

func uniqueBreachNodes(breaches []nodeBreach) map[string]struct{} {
	set := make(map[string]struct{}, len(breaches))
	for _, b := range breaches {
		set[b.node] = struct{}{}
	}
	return set
}

func median(vals []float64) float64 {
	n := len(vals)
	if n == 0 {
		return 0
	}
	cp := slices.Clone(vals)
	slices.Sort(cp)
	mid := n / 2
	if n%2 == 1 {
		return cp[mid]
	}
	return (cp[mid-1] + cp[mid]) / 2.0
}

func mad(vals []float64, med float64) float64 {
	if len(vals) == 0 {
		return 0
	}
	devs := make([]float64, len(vals))
	for i, v := range vals {
		devs[i] = math.Abs(v - med)
	}
	return median(devs)
}
