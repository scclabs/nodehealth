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

package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// DomainCorrelationSpec configures topology-domain correlated failure suppression
// to prevent shared infrastructure outages (ToR/Leaf switches, NVLink domains,
// PDUs, cooling CDUs, or shared storage bursts) from exhausting pool budgets.
type DomainCorrelationSpec struct {
	// TopologyLabels lists Node label keys defining shared failure domains
	// (e.g. "network.scclabs.dev/tor", "topology.kubernetes.io/rack").
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=4
	// +kubebuilder:validation:items:MinLength=1
	// +kubebuilder:validation:items:MaxLength=253
	TopologyLabels []string `json:"topologyLabels"`

	// Window is the rolling burst detection window (defaults to 2m).
	// +optional
	Window *metav1.Duration `json:"window,omitempty"`

	// MinAffectedNodes is the minimum number of distinct nodes in the same
	// topology domain reporting the same fault within Window to trip domain
	// correlation suppression (defaults to 3).
	// +kubebuilder:validation:Minimum=2
	// +kubebuilder:validation:Maximum=1000
	// +optional
	MinAffectedNodes *int32 `json:"minAffectedNodes,omitempty"`

	// MaxDomainPercent optionally trips domain correlation when the fraction of
	// affected nodes in a topology domain reaches this percentage (1-100; 0 disables).
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=100
	// +optional
	MaxDomainPercent *int32 `json:"maxDomainPercent,omitempty"`

	// Cooldown is how long a tripped domain remains suppressed after correlated
	// faults stop arriving (defaults to 10m).
	// +optional
	Cooldown *metav1.Duration `json:"cooldown,omitempty"`
}

// BudgetSpec configures the quarantine blast-radius circuit breaker for a node pool.
// +kubebuilder:validation:XValidation:rule="!has(self.maxSuspectedPercent) || !has(self.maxUnhealthyPercent) || self.maxUnhealthyPercent == 0 || self.maxSuspectedPercent <= self.maxUnhealthyPercent || self.maxSuspectedPercent == 100",message="maxSuspectedPercent must be <= maxUnhealthyPercent (or 100 to share the full pool budget)"
type BudgetSpec struct {
	// MaxUnhealthyPercent is the maximum percentage of pool nodes that may be
	// quarantined simultaneously (unhealthy + suspected combined).
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=100
	// +optional
	MaxUnhealthyPercent *int32 `json:"maxUnhealthyPercent,omitempty"`

	// MinAllowed is the floor on the number of nodes that may be quarantined in
	// the pool regardless of pool size.
	// +kubebuilder:validation:Minimum=0
	// +optional
	MinAllowed *int32 `json:"minAllowed,omitempty"`

	// MaxSuspectedPercent is the optional maximum percentage of pool nodes that
	// may hold the suspected taint simultaneously, reserving remaining pool
	// budget headroom for L1/confirmed unhealthy faults. Omit to inherit the
	// controller default (shared full budget when unset); set 0 with
	// maxSuspectedMin for an exact fixed suspected node cap, or 100 to
	// explicitly share the full pool budget.
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=100
	// +optional
	MaxSuspectedPercent *int32 `json:"maxSuspectedPercent,omitempty"`

	// MaxSuspectedMin is the floor on the number of suspected nodes allowed when
	// maxSuspectedPercent is active (or the exact fixed suspected node cap when
	// maxSuspectedPercent is 0). Clamped to the pool's overall quarantine budget
	// limit. Defaults to 0 when omitted.
	// +kubebuilder:validation:Minimum=0
	// +optional
	MaxSuspectedMin *int32 `json:"maxSuspectedMin,omitempty"`

	// DomainCorrelation configures optional topology-domain correlated failure
	// suppression to prevent switch/rack/CDU/storage bursts from exhausting pool
	// quarantine budgets and standby reserves.
	// +optional
	DomainCorrelation *DomainCorrelationSpec `json:"domainCorrelation,omitempty"`
}

// AggregationSpec configures multi-task aggregation for Suspected NodeReports.
type AggregationSpec struct {
	// MinDistinctTasks is the minimum number of distinct tasks that must report a
	// node within Window before it is quarantined as suspected.
	// +kubebuilder:validation:Minimum=1
	// +optional
	MinDistinctTasks *int32 `json:"minDistinctTasks,omitempty"`

	// Window is the rolling aggregation time window for Suspected reports.
	// +optional
	Window *metav1.Duration `json:"window,omitempty"`

	// RequireDistinctNamespaces requires tenant-pod and event-bridged Suspected
	// reports to originate from distinct TaskRef namespaces before reaching
	// MinDistinctTasks (defaults to false).
	// +optional
	RequireDistinctNamespaces *bool `json:"requireDistinctNamespaces,omitempty"`

	// TrustedSources lists NodeReport.spec.source values from trusted cluster-level
	// infrastructure detectors (e.g. "nodehealth-l1-condition", "nodehealth-straggler")
	// that may enter L2 suspected verification with a single report without waiting
	// for MinDistinctTasks. Event-bridged and tenant-pod reports are never trusted.
	// +kubebuilder:validation:MaxItems=16
	// +kubebuilder:validation:items:MaxLength=128
	// +optional
	TrustedSources []string `json:"trustedSources,omitempty"`
}

// CooldownSpec configures diagnostic cooldown and flapping protection for a pool.
type CooldownSpec struct {
	// DiagnosticCooldown is the minimum duration after a Cleared verdict before
	// another automatic diagnostic Job may be scheduled on the same node.
	// +optional
	DiagnosticCooldown *metav1.Duration `json:"diagnosticCooldown,omitempty"`

	// FlappingWindow is the rolling window used to count recent diagnostic runs
	// for flapping detection.
	// +optional
	FlappingWindow *metav1.Duration `json:"flappingWindow,omitempty"`

	// MaxDiagnosticsPerWindow is the maximum number of automatic diagnostics
	// allowed on a node within FlappingWindow before flapping protection triggers.
	// +kubebuilder:validation:Minimum=0
	// +optional
	MaxDiagnosticsPerWindow *int32 `json:"maxDiagnosticsPerWindow,omitempty"`
}

// MetricRule defines one named threshold check evaluated against parsed diagnostic metrics.
type MetricRule struct {
	// Name matches DiagnosticMetric.Name (exact match).
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=64
	Name string `json:"name"`

	// Operator compares the observed metric against Threshold ("gte", "lte", or "eq").
	// +kubebuilder:validation:Enum=gte;lte;eq
	// +kubebuilder:default=gte
	// +optional
	Operator string `json:"operator,omitempty"`

	// Threshold is the finite decimal threshold value serialized as a string.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=32
	Threshold string `json:"threshold"`

	// Required fails verification when the named metric is absent from diagnostic logs.
	// Defaults to true when omitted.
	// +kubebuilder:default=true
	// +optional
	Required *bool `json:"required,omitempty"`
}

// DrainSpec configures per-pool safe drain overrides for confirmed unhealthy nodes.
// Enabling drain in a policy requires global --enable-drain=true (RBAC security ceiling).
type DrainSpec struct {
	// Enabled controls whether confirmed unhealthy nodes in this pool are drained.
	// +optional
	Enabled *bool `json:"enabled,omitempty"`

	// Timeout overrides the per-node safe drain timeout before marking DrainTimeout.
	// +optional
	Timeout *metav1.Duration `json:"timeout,omitempty"`

	// PreDrainGracePeriod optionally delays Pod eviction after quarantine so
	// training workloads notified via NodeDrainPending can flush an emergency
	// checkpoint and exit gracefully before eviction begins (0s disables).
	// +optional
	PreDrainGracePeriod *metav1.Duration `json:"preDrainGracePeriod,omitempty"`

	// SkipNamespaces overrides the list of namespaces skipped during safe drain.
	// +kubebuilder:validation:MaxItems=32
	// +kubebuilder:validation:items:MaxLength=63
	// +optional
	SkipNamespaces []string `json:"skipNamespaces,omitempty"`
}

// DiagnosticProfile defines one diagnostic benchmark configuration and the fault
// reasons it handles.
type DiagnosticProfile struct {
	// Name uniquely identifies this diagnostic profile within the policy.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	Name string `json:"name"`

	// MatchReasons lists NodeReport spec.reason values routed to this profile.
	// +kubebuilder:validation:MaxItems=32
	// +kubebuilder:validation:items:MaxLength=128
	// +optional
	MatchReasons []string `json:"matchReasons,omitempty"`

	// Image is the container image used to run the diagnostic benchmark Job.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=512
	Image string `json:"image"`

	// Command overrides the container entrypoint/command for the diagnostic Job.
	// +kubebuilder:validation:MaxItems=16
	// +kubebuilder:validation:items:MaxLength=4096
	// +optional
	Command []string `json:"command,omitempty"`

	// Args specifies container arguments for shell-free direct exec mode. When Args
	// is set or Command has more than one element, the controller executes directly
	// without wrapping in /bin/sh -c.
	// +kubebuilder:validation:MaxItems=32
	// +kubebuilder:validation:items:MaxLength=1024
	// +optional
	Args []string `json:"args,omitempty"`

	// GPUCount is the number of accelerator devices requested by the Job.
	// +kubebuilder:validation:Minimum=0
	// +optional
	GPUCount int32 `json:"gpuCount,omitempty"`

	// AcceleratorResource overrides the device-plugin resource name requested by
	// this profile (e.g. "nvidia.com/gpu", "amd.com/gpu", "huawei.com/Ascend910").
	// +kubebuilder:validation:MaxLength=128
	// +optional
	AcceleratorResource string `json:"acceleratorResource,omitempty"`

	// RuntimeClassName specifies the Kubernetes RuntimeClass for the diagnostic
	// Pod (e.g. "nvidia" when the GPU runtime is not the node default).
	// +kubebuilder:validation:MaxLength=253
	// +optional
	RuntimeClassName string `json:"runtimeClassName,omitempty"`

	// CPULimit overrides the default CPU limit for the diagnostic container
	// (e.g. "4", or "0" to disable). Empty inherits the controller default.
	// +kubebuilder:validation:MaxLength=32
	// +optional
	CPULimit string `json:"cpuLimit,omitempty"`

	// MemoryLimit overrides the default memory limit for the diagnostic container
	// (e.g. "8Gi", or "0" to disable). Empty inherits the controller default.
	// +kubebuilder:validation:MaxLength=32
	// +optional
	MemoryLimit string `json:"memoryLimit,omitempty"`

	// TmpSizeLimit configures the size limit of the writable /tmp EmptyDir volume
	// mounted under readOnlyRootFilesystem (defaults to "256Mi"; "0" disables).
	// +kubebuilder:validation:MaxLength=32
	// +optional
	TmpSizeLimit string `json:"tmpSizeLimit,omitempty"`

	// ShmSize configures an in-memory /dev/shm volume size limit (e.g. "4Gi").
	// +kubebuilder:validation:MaxLength=32
	// +optional
	ShmSize string `json:"shmSize,omitempty"`

	// StorageTestPath optionally specifies a clean absolute host directory mounted
	// into the diagnostic container (HostPathDirectory) for storage I/O benchmarks
	// such as fio. Requires matching the controller's
	// --allowed-diagnostic-hostpath-prefixes allowlist (disabled by default).
	// +kubebuilder:validation:MaxLength=256
	// +optional
	StorageTestPath string `json:"storageTestPath,omitempty"`

	// Env specifies literal key-value environment variables injected into the
	// diagnostic container (e.g. NCCL_IB_HCA, NCCL_DEBUG, UCX_NET_DEVICES).
	// +kubebuilder:validation:MaxProperties=32
	// +optional
	Env map[string]string `json:"env,omitempty"`

	// ExtraResources specifies additional extended resources (e.g. RDMA devices)
	// requested by the diagnostic container.
	// +kubebuilder:validation:MaxProperties=16
	// +optional
	ExtraResources map[string]string `json:"extraResources,omitempty"`

	// AllowIPCLock adds the IPC_LOCK capability to the diagnostic container when
	// required for RDMA/InfiniBand benchmarks.
	// +optional
	AllowIPCLock bool `json:"allowIPCLock,omitempty"`

	// HostNetwork enables host networking on the diagnostic Pod when required for
	// RDMA/InfiniBand benchmarks.
	// +optional
	HostNetwork bool `json:"hostNetwork,omitempty"`

	// RunAsNonRoot enforces non-root execution on the diagnostic Pod when true.
	// When the controller enforces --diagnostic-run-as-non-root=true, policies may
	// not override this to false.
	// +optional
	RunAsNonRoot *bool `json:"runAsNonRoot,omitempty"`

	// ImagePullSecrets lists Secret names used to pull private diagnostic images.
	// +kubebuilder:validation:MaxItems=16
	// +kubebuilder:validation:items:MaxLength=253
	// +optional
	ImagePullSecrets []string `json:"imagePullSecrets,omitempty"`

	// PriorityClassName specifies an optional Kubernetes PriorityClass for the
	// diagnostic Pod (e.g. a low-priority class for idle-node Patrol jobs).
	// +kubebuilder:validation:MaxLength=253
	// +optional
	PriorityClassName string `json:"priorityClassName,omitempty"`

	// PendingTimeoutSeconds optionally bounds how long a Patrol diagnostic Job
	// may remain Pending before yielding cleanly as Cleared(NodeBusy) and
	// deleting the Job (0 disables).
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=3600
	// +optional
	PendingTimeoutSeconds int64 `json:"pendingTimeoutSeconds,omitempty"`

	// StartTimeoutSeconds optionally bounds how long a diagnostic Job may wait
	// before its container starts running (e.g. queuing behind existing workloads)
	// before aborting as Inconclusive without escalating to unhealthy (0 disables
	// the separate start deadline and relies on TimeoutSeconds).
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=86400
	// +optional
	StartTimeoutSeconds *int64 `json:"startTimeoutSeconds,omitempty"`

	// ImagePullGraceSeconds optionally bounds how long a diagnostic Pod may stay
	// in ErrImagePull/ImagePullBackOff/RegistryUnavailable after scheduling
	// before aborting as Inconclusive (0 fails immediately on detection).
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=3600
	// +optional
	ImagePullGraceSeconds *int64 `json:"imagePullGraceSeconds,omitempty"`

	// TimeoutSeconds is the execution timeout in seconds for the diagnostic Job.
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=86400
	// +optional
	TimeoutSeconds int64 `json:"timeoutSeconds,omitempty"`

	// MetricRules specifies named multi-metric threshold checks evaluated against
	// all metrics parsed from the diagnostic Job logs. When non-empty, MetricRules
	// takes precedence over MinMetricValue/MetricOperator.
	// +kubebuilder:validation:MaxItems=16
	// +optional
	MetricRules []MetricRule `json:"metricRules,omitempty"`

	// MinMetricValue is the decimal threshold value (serialized as a string) used
	// to evaluate the last parsed diagnostic metric when MetricRules is empty.
	//
	// Deprecated: prefer MetricRules for structured named threshold checks;
	// scheduled for consolidation in v1beta1.
	// +optional
	MinMetricValue string `json:"minMetricValue,omitempty"`

	// MetricOperator controls how the last parsed metric is compared against
	// MinMetricValue ("gte" for throughput/bandwidth, "lte" for latency/errors).
	//
	// Deprecated: prefer MetricRules for structured named threshold checks;
	// scheduled for consolidation in v1beta1.
	// +kubebuilder:validation:Enum=gte;lte
	// +optional
	MetricOperator string `json:"metricOperator,omitempty"`

	// PeerMode controls whether diagnostics execute purely on the target node
	// ("SingleNode", default) or borrow a healthy standby node as a temporary
	// Golden Peer ("GoldenPeer") for real cross-node RDMA/fabric benchmarks.
	// +kubebuilder:validation:Enum=SingleNode;GoldenPeer
	// +optional
	PeerMode string `json:"peerMode,omitempty"`

	// PeerFallbackMode controls behavior when PeerMode is GoldenPeer but no
	// healthy idle standby peer is available ("FallbackLocal" default, or "Inconclusive").
	// +kubebuilder:validation:Enum=FallbackLocal;Inconclusive
	// +optional
	PeerFallbackMode string `json:"peerFallbackMode,omitempty"`

	// PeerPort specifies the base TCP port used by the Golden Peer responder
	// Job when PeerMode is GoldenPeer (defaults to 18515).
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=65535
	// +optional
	PeerPort int32 `json:"peerPort,omitempty"`
}

// DiagnosticsSpec configures the diagnostic benchmark profiles for a node pool.
// +kubebuilder:validation:XValidation:rule="!has(self.defaultProfile) || size(self.defaultProfile) == 0 || (has(self.profiles) && self.profiles.exists(p, p.name == self.defaultProfile))",message="defaultProfile must reference an existing profile name"
type DiagnosticsSpec struct {
	// DefaultProfile is the name of the fallback profile used when no profile's
	// MatchReasons matches the NodeReport reason.
	// +optional
	DefaultProfile string `json:"defaultProfile,omitempty"`

	// Profiles lists the available diagnostic benchmark profiles for this pool.
	// +kubebuilder:validation:MaxItems=32
	// +listType=map
	// +listMapKey=name
	// +optional
	Profiles []DiagnosticProfile `json:"profiles,omitempty"`
}

// FailoverSpec configures per-pool standby failover replenishment and priority gating.
type FailoverSpec struct {
	// StandbyTargetPerTopology is the target number of standby (plus active
	// reserved) nodes maintained per matching hardware/topology bucket when
	// verified nodes recover from unhealthy quarantine (0 disables automatic refill).
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=100
	// +optional
	StandbyTargetPerTopology *int32 `json:"standbyTargetPerTopology,omitempty"`

	// MinWorkloadPriority optionally requires the displaced primary workload's
	// Pod priority to be >= this value before reserving a scarce standby node.
	// +optional
	MinWorkloadPriority *int32 `json:"minWorkloadPriority,omitempty"`
}

// ExpectedAllocatableSpec enforces minimum allocatable accelerator/RDMA device
// counts on Ready nodes to detect missing GPUs or HCAs (capacity drift).
type ExpectedAllocatableSpec struct {
	// Resources maps Node status.allocatable resource names to minimum required
	// quantities (e.g. {"nvidia.com/gpu": "8", "rdma/hca": "8"}).
	// +kubebuilder:validation:MinProperties=1
	// +kubebuilder:validation:MaxProperties=8
	Resources map[string]string `json:"resources"`

	// Action selects QuarantineUnhealthy (default) or QuarantineSuspected when
	// allocatable capacity stays below the expected baseline past HoldDuration.
	// +kubebuilder:default=QuarantineUnhealthy
	// +optional
	Action ConditionAction `json:"action,omitempty"`

	// HoldDuration is how long a capacity deficit on a Ready node must persist
	// before triggering isolation (defaults to 2m).
	// +optional
	HoldDuration *metav1.Duration `json:"holdDuration,omitempty"`
}

// RemediationStepAction identifies one decoupled remediation action requested
// via Node annotations/events for external remediation agents.
// +kubebuilder:validation:Enum=GPUReset;RestartRuntime;NodeReboot
type RemediationStepAction string

const (
	// RemediationActionGPUReset requests a GPU/driver reset on the drained unhealthy node.
	RemediationActionGPUReset RemediationStepAction = "GPUReset"
	// RemediationActionRestartRuntime requests restarting device-plugin/fabricmanager/runtime services.
	RemediationActionRestartRuntime RemediationStepAction = "RestartRuntime"
	// RemediationActionNodeReboot requests a controlled host reboot.
	RemediationActionNodeReboot RemediationStepAction = "NodeReboot"
)

// RemediationStep configures one stage of the tiered remediation ladder.
type RemediationStep struct {
	// Action is the remediation operation requested at this ladder stage.
	Action RemediationStepAction `json:"action"`

	// Timeout bounds how long the controller waits for an external agent to
	// report Succeeded/Failed before advancing to the next step (defaults to 10m).
	// +optional
	Timeout *metav1.Duration `json:"timeout,omitempty"`
}

// RemediationSpec configures the decoupled tiered auto-remediation state machine
// for confirmed unhealthy nodes. Enabling requires global --enable-remediation=true.
type RemediationSpec struct {
	// Enabled activates tiered auto-remediation requests for confirmed unhealthy nodes.
	// +optional
	Enabled *bool `json:"enabled,omitempty"`

	// Steps defines the ordered escalation ladder (e.g. [GPUReset, NodeReboot]).
	// +kubebuilder:validation:MaxItems=4
	// +optional
	Steps []RemediationStep `json:"steps,omitempty"`

	// MatchReasons optionally limits auto-remediation to unhealthy nodes whose
	// quarantine reason matches one of these values (empty allows any reason).
	// +kubebuilder:validation:MaxItems=32
	// +kubebuilder:validation:items:MinLength=1
	// +kubebuilder:validation:items:MaxLength=128
	// +optional
	MatchReasons []string `json:"matchReasons,omitempty"`

	// RequireDrained waits until nodehealth.scclabs.dev/drain-state == Drained
	// before issuing remediation requests (defaults to true when drain is enabled).
	// +optional
	RequireDrained *bool `json:"requireDrained,omitempty"`

	// MaxConcurrent caps how many nodes in this pool may undergo remediation
	// simultaneously (defaults to 1).
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=100
	// +optional
	MaxConcurrent *int32 `json:"maxConcurrent,omitempty"`

	// MaxAttemptsPerWindow caps total remediation attempts per node within Window
	// before escalating to repair-required/RMA (defaults to 2).
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=10
	// +optional
	MaxAttemptsPerWindow *int32 `json:"maxAttemptsPerWindow,omitempty"`

	// Window is the rolling anti-loop window for counting remediation attempts
	// per node (defaults to 24h).
	// +optional
	Window *metav1.Duration `json:"window,omitempty"`

	// TriggerVerifyAfterRemediation automatically creates an action=Verify
	// NodeReport after the external agent marks a step Succeeded (defaults to true).
	// +optional
	TriggerVerifyAfterRemediation *bool `json:"triggerVerifyAfterRemediation,omitempty"`
}

// ConditionAction selects how L1 reacts when a matched NodeCondition persists past HoldDuration.
// +kubebuilder:validation:Enum=QuarantineUnhealthy;QuarantineSuspected
type ConditionAction string

const (
	// ConditionActionUnhealthy directly applies the permanent unhealthy taint (default).
	ConditionActionUnhealthy ConditionAction = "QuarantineUnhealthy"
	// ConditionActionSuspected files a trusted Suspected NodeReport so L2/L3 applies
	// the non-disruptive suspected taint and runs diagnostic verification without
	// interrupting running workloads.
	ConditionActionSuspected ConditionAction = "QuarantineSuspected"
)

// ConditionPolicyRule configures per-condition L1 severity, action, and hold duration.
type ConditionPolicyRule struct {
	// Type is the Kubernetes NodeCondition type (e.g. "GPUXidError", "GPUThrottled").
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=128
	Type string `json:"type"`

	// UnhealthyStatus is the NodeCondition status considered unhealthy
	// ("True", "False", or "Unknown"). Defaults to "True".
	// +kubebuilder:validation:Enum=True;False;Unknown
	// +kubebuilder:default=True
	// +optional
	UnhealthyStatus string `json:"unhealthyStatus,omitempty"`

	// Action selects QuarantineUnhealthy (default, immediate permanent taint) or
	// QuarantineSuspected (non-disruptive suspected taint + L3 verification report).
	// +kubebuilder:default=QuarantineUnhealthy
	// +optional
	Action ConditionAction `json:"action,omitempty"`

	// HoldDuration overrides spec.conditionHoldDuration for this condition rule.
	// +optional
	HoldDuration *metav1.Duration `json:"holdDuration,omitempty"`

	// ReportReason overrides NodeReport.spec.reason created when Action is
	// QuarantineSuspected (defaults to Type when omitted).
	// +kubebuilder:validation:MaxLength=128
	// +optional
	ReportReason string `json:"reportReason,omitempty"`
}

// NodeHealthPolicySpec defines health isolation, budget, cooldown, and diagnostic
// settings for a selected pool of nodes.
type NodeHealthPolicySpec struct {
	// Priority determines which policy owns a node when multiple policies match.
	// Higher values take precedence; ties are broken lexicographically by name.
	// +kubebuilder:default=0
	// +kubebuilder:validation:Minimum=-10000
	// +kubebuilder:validation:Maximum=10000
	// +optional
	Priority int32 `json:"priority,omitempty"`

	// NodeSelector selects the Kubernetes Nodes governed by this policy.
	// +optional
	NodeSelector *metav1.LabelSelector `json:"nodeSelector,omitempty"`

	// UnhealthyConditions lists NodeCondition rules (e.g. "GPUXidError=True")
	// that trigger L1 deterministic quarantine.
	// +kubebuilder:validation:MaxItems=32
	// +kubebuilder:validation:items:MaxLength=128
	// +optional
	UnhealthyConditions []string `json:"unhealthyConditions,omitempty"`

	// ConditionRules defines per-condition L1 rules with independent holdDuration
	// and QuarantineUnhealthy / QuarantineSuspected action routing.
	// +kubebuilder:validation:MaxItems=32
	// +listType=map
	// +listMapKey=type
	// +optional
	ConditionRules []ConditionPolicyRule `json:"conditionRules,omitempty"`

	// ConditionHoldDuration is the minimum time an unhealthy NodeCondition must
	// persist before L1 quarantine is applied.
	// +optional
	ConditionHoldDuration *metav1.Duration `json:"conditionHoldDuration,omitempty"`

	// AutoClearHealthy controls whether the controller automatically removes the
	// unhealthy taint when all unhealthy NodeConditions recover.
	// +optional
	AutoClearHealthy *bool `json:"autoClearHealthy,omitempty"`

	// DryRun enables shadow mode for nodes governed by this policy without
	// mutating Node taints or launching diagnostic Jobs. Global --dry-run=true
	// always takes precedence and cannot be overridden to false by a policy.
	// +optional
	DryRun *bool `json:"dryRun,omitempty"`

	// Drain configures optional per-pool safe drain overrides for confirmed
	// unhealthy nodes. Enabling drain requires global --enable-drain=true.
	// +optional
	Drain *DrainSpec `json:"drain,omitempty"`

	// Budget configures the quarantine blast-radius circuit breaker for this pool.
	// +optional
	Budget *BudgetSpec `json:"budget,omitempty"`

	// Aggregation configures multi-task aggregation for Suspected reports.
	// +optional
	Aggregation *AggregationSpec `json:"aggregation,omitempty"`

	// Cooldown configures diagnostic cooldown and flapping protection.
	// +optional
	Cooldown *CooldownSpec `json:"cooldown,omitempty"`

	// Diagnostics configures active diagnostic benchmark profiles for this pool.
	// +optional
	Diagnostics *DiagnosticsSpec `json:"diagnostics,omitempty"`

	// Failover configures per-pool standby node failover and replenishment settings.
	// +optional
	Failover *FailoverSpec `json:"failover,omitempty"`

	// ExpectedAllocatable enforces minimum allocatable GPU/RDMA device counts on
	// Ready nodes to detect missing devices (capacity drift).
	// +optional
	ExpectedAllocatable *ExpectedAllocatableSpec `json:"expectedAllocatable,omitempty"`

	// Remediation configures the optional decoupled tiered auto-remediation state
	// machine for confirmed unhealthy nodes (requires global --enable-remediation=true).
	// +optional
	Remediation *RemediationSpec `json:"remediation,omitempty"`
}

// NodeHealthPolicyStatus reports the live pool size and quarantine budget usage.
type NodeHealthPolicyStatus struct {
	// PoolNodes is the number of nodes currently governed by this policy.
	PoolNodes int32 `json:"poolNodes,omitempty"`

	// QuarantinedNodes is the number of pool nodes currently quarantined.
	QuarantinedNodes int32 `json:"quarantinedNodes,omitempty"`

	// UnhealthyNodes is the number of pool nodes currently holding the permanent
	// unhealthy taint.
	UnhealthyNodes int32 `json:"unhealthyNodes,omitempty"`

	// SuspectedNodes is the number of pool nodes currently holding the temporary
	// suspected taint.
	SuspectedNodes int32 `json:"suspectedNodes,omitempty"`

	// BudgetLimit is the current maximum number of pool nodes allowed to be
	// quarantined simultaneously.
	BudgetLimit int32 `json:"budgetLimit,omitempty"`

	// SuspectedBudgetLimit is the current effective maximum number of pool nodes
	// allowed to hold the suspected taint simultaneously (equals BudgetLimit when
	// no separate suspected sub-cap is configured).
	SuspectedBudgetLimit int32 `json:"suspectedBudgetLimit,omitempty"`

	// ObservedGeneration is the last spec generation reconciled.
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// Conditions are standard Kubernetes conditions.
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Cluster,shortName=nhp
// +kubebuilder:printcolumn:name="Priority",type=integer,JSONPath=`.spec.priority`
// +kubebuilder:printcolumn:name="PoolNodes",type=integer,JSONPath=`.status.poolNodes`
// +kubebuilder:printcolumn:name="Quarantined",type=integer,JSONPath=`.status.quarantinedNodes`
// +kubebuilder:printcolumn:name="BudgetLimit",type=integer,JSONPath=`.status.budgetLimit`
// +kubebuilder:printcolumn:name="SuspectedLimit",type=integer,JSONPath=`.status.suspectedBudgetLimit`,priority=1
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// NodeHealthPolicy defines per-pool node health isolation and diagnostic rules.
type NodeHealthPolicy struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   NodeHealthPolicySpec   `json:"spec,omitempty"`
	Status NodeHealthPolicyStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// NodeHealthPolicyList contains a list of NodeHealthPolicy.
type NodeHealthPolicyList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []NodeHealthPolicy `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(scheme *runtime.Scheme) error {
		scheme.AddKnownTypes(SchemeGroupVersion, &NodeHealthPolicy{}, &NodeHealthPolicyList{})
		return nil
	})
}
