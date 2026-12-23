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

package nodehealth

import (
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/labels"

	nhv1alpha1 "github.com/scclabs/nodehealth/api/v1alpha1"
)

const (
	// DefaultAcceleratorResource is the default device-plugin resource name
	// requested by diagnostic Jobs when not overridden.
	DefaultAcceleratorResource = "nvidia.com/gpu"

	// DiagnosticPeerModeSingleNode runs diagnostics solely on the target node (default).
	DiagnosticPeerModeSingleNode = "SingleNode"
	// DiagnosticPeerModeGoldenPeer borrows a healthy idle standby node as a peer responder.
	DiagnosticPeerModeGoldenPeer = "GoldenPeer"

	// PeerFallbackModeLocal falls back to local loopback diagnostics when no Golden Peer is available.
	PeerFallbackModeLocal = "FallbackLocal"
	// PeerFallbackModeInconclusive terminates as Inconclusive when no Golden Peer is available.
	PeerFallbackModeInconclusive = "Inconclusive"

	// DefaultGoldenPeerPort is the default TCP base port for Golden Peer RDMA responder Jobs.
	DefaultGoldenPeerPort = int32(18515)

	defaultPoolLabel = "default"
	maxEnvKeyLen     = 256
	maxEnvValueLen   = 2048
)

// PolicySecurityConfig enforces global security ceilings that NodeHealthPolicy
// CRs may not exceed.
type PolicySecurityConfig struct {
	AllowHostNetwork        bool
	AllowIPCLock            bool
	EnableDrain             bool
	EnableRemediation       bool
	RequireRunAsNonRoot     bool
	MaxCPULimit             string
	MaxMemoryLimit          string
	MaxTmpSizeLimit         string
	MaxShmSize              string
	AllowedImagePrefixes    []string
	AllowedHostPathPrefixes []string
}

// SecurityPolicyError indicates that a NodeHealthPolicy violated the global
// security ceiling configured on the controller.
type SecurityPolicyError struct {
	Message string
}

// Error implements the error interface.
func (e *SecurityPolicyError) Error() string {
	return e.Message
}

// CompiledMetricRule holds one validated named metric threshold rule.
type CompiledMetricRule struct {
	Name      string
	Operator  string
	Threshold float64
	Required  bool
}

// DiagnosticProfileConfig holds the compiled configuration for one diagnostic
// benchmark profile.
type DiagnosticProfileConfig struct {
	Name                  string
	MatchReasons          []string
	Image                 string
	Command               []string
	Args                  []string
	GPUCount              int32
	AcceleratorResource   string
	RuntimeClassName      string
	CPULimit              string
	MemoryLimit           string
	TmpSizeLimit          string
	ShmSize               string
	StorageTestPath       string
	Env                   map[string]string
	ExtraResources        corev1.ResourceList
	AllowIPCLock          bool
	HostNetwork           bool
	RunAsNonRoot          bool
	RunAsUser             *int64
	ImagePullSecrets      []string
	PriorityClassName     string
	PendingTimeoutSeconds int64
	StartTimeoutSeconds   int64
	ImagePullGraceSeconds int64
	TimeoutSeconds        int64
	MetricRules           []CompiledMetricRule
	MinMetricValue        float64
	MetricOperator        string
	PeerMode              string
	PeerFallbackMode      string
	PeerPort              int32
}

// DomainCorrelationConfig holds the compiled topology-domain correlation settings.
type DomainCorrelationConfig struct {
	TopologyLabels   []string
	Window           time.Duration
	MinAffectedNodes int
	MaxDomainPercent int
	Cooldown         time.Duration
}

// Enabled reports whether topology-domain correlation suppression is active.
func (c DomainCorrelationConfig) Enabled() bool {
	return len(c.TopologyLabels) > 0 && (c.MinAffectedNodes >= 2 || c.MaxDomainPercent > 0)
}

// ExpectedAllocatableConfig holds compiled minimum allocatable device guard rules.
type ExpectedAllocatableConfig struct {
	Resources    corev1.ResourceList
	Action       nhv1alpha1.ConditionAction
	HoldDuration time.Duration
}

// Enabled reports whether allocatable capacity drift detection is active.
func (c ExpectedAllocatableConfig) Enabled() bool {
	return len(c.Resources) > 0
}

// RemediationStepConfig holds one compiled remediation ladder step.
type RemediationStepConfig struct {
	Action  nhv1alpha1.RemediationStepAction
	Timeout time.Duration
}

// RemediationConfig holds compiled decoupled tiered auto-remediation settings.
type RemediationConfig struct {
	Enabled                       bool
	Steps                         []RemediationStepConfig
	MatchReasons                  []string
	RequireDrained                bool
	MaxConcurrent                 int
	MaxAttemptsPerWindow          int
	Window                        time.Duration
	TriggerVerifyAfterRemediation bool
}

// ResolvedPolicy holds all effective node health settings for a node, derived
// either from a matching NodeHealthPolicy or the CLI default fallback.
type ResolvedPolicy struct {
	PolicyName                  string
	UnhealthyConditions         []ConditionRule
	ConditionHoldDuration       time.Duration
	AutoClearHealthy            bool
	DryRun                      bool
	DrainEnabled                bool
	DrainTimeout                time.Duration
	DrainPreGracePeriod         time.Duration
	DrainPreGraceSet            bool
	DrainSkipNamespaces         []string
	Budget                      QuarantineBudget
	DomainCorrelation           DomainCorrelationConfig
	ExpectedAllocatable         ExpectedAllocatableConfig
	Remediation                 RemediationConfig
	MinDistinctTasks            int
	AggregationWindow           time.Duration
	RequireDistinctNamespaces   bool
	TrustedSources              []string
	DiagnosticCooldown          time.Duration
	FlappingWindow              time.Duration
	MaxDiagnosticsPerWindow     int
	StandbyTargetPerTopology    int
	FailoverMinWorkloadPriority *int32
	DefaultProfile              DiagnosticProfileConfig
	Profiles                    []DiagnosticProfileConfig
}

// SelectDiagnosticProfileByName returns the named profile if found in Profiles
// or matching DefaultProfile.Name; otherwise it falls back to
// SelectDiagnosticProfile(reason).
func (p ResolvedPolicy) SelectDiagnosticProfileByName(profileName, reason string) DiagnosticProfileConfig {
	name := strings.TrimSpace(profileName)
	if name != "" {
		for _, prof := range p.Profiles {
			if prof.Name == name {
				return prof
			}
		}
		if p.DefaultProfile.Name == name {
			return p.DefaultProfile
		}
	}
	return p.SelectDiagnosticProfile(reason)
}

// SelectDiagnosticProfile returns the first profile whose MatchReasons contains
// reason (exact match), else the profile matching DefaultProfile.Name, else DefaultProfile.
func (p ResolvedPolicy) SelectDiagnosticProfile(reason string) DiagnosticProfileConfig {
	if reason != "" {
		for _, prof := range p.Profiles {
			if slices.Contains(prof.MatchReasons, reason) {
				return prof
			}
		}
	}
	if p.DefaultProfile.Name != "" {
		for _, prof := range p.Profiles {
			if prof.Name == p.DefaultProfile.Name {
				return prof
			}
		}
	}
	return p.DefaultProfile
}

type compiledPolicy struct {
	name        string
	priority    int32
	generation  int64
	selectorKey string
	selector    labels.Selector
	tracker     *PoolTracker
	prevNodes   atomic.Pointer[[]string]
	resolved    ResolvedPolicy
}

// indexedPolicy binds an immutable compiledPolicy to its priority rank within a
// specific policySnapshot without mutating the shared compiledPolicy struct.
type indexedPolicy struct {
	cp       *compiledPolicy
	index    int
	singleEq bool
}

// eqIndexBucket maps one label key to value -> priority-ordered candidate policies.
type eqIndexBucket struct {
	key   string
	byVal map[string][]indexedPolicy
}

type policySnapshot struct {
	version                uint64
	policies               []*compiledPolicy
	byName                 map[string]*compiledPolicy
	eqBuckets              []eqIndexBucket
	fallbackPolicies       []indexedPolicy
	watchedLabelKeys       []string
	watchAllLabels         bool
	watchedConditions      []corev1.NodeConditionType
	watchedAllocatableKeys []corev1.ResourceName
}

const ownerCacheShards = 64

type ownerShard struct {
	mu sync.RWMutex
	m  map[string]ownerCacheEntry
}

type ownerCacheEntry struct {
	policyName     string
	matchesDefault bool
	snapVersion    uint64
	labelHash      uint64
}
