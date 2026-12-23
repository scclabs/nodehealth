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

// NodeReportSeverity distinguishes suspected faults (require aggregation +
// diagnostic verification) from confirmed faults.
// +kubebuilder:validation:Enum=Suspected;Confirmed
type NodeReportSeverity string

const (
	SeveritySuspected NodeReportSeverity = "Suspected"
	SeverityConfirmed NodeReportSeverity = "Confirmed"
)

// NodeReportAction distinguishes standard fault reports, post-repair
// verification requests, and proactive idle-node patrols.
// +kubebuilder:validation:Enum=Report;Verify;Patrol
type NodeReportAction string

const (
	ActionReport NodeReportAction = "Report"
	ActionVerify NodeReportAction = "Verify"
	ActionPatrol NodeReportAction = "Patrol"
)

// NodeReportPhase tracks the lifecycle of a node health report.
// +kubebuilder:validation:Enum=Pending;BlockedByBudget;Diagnosing;Cleared;ConfirmedUnhealthy;Inconclusive
type NodeReportPhase string

const (
	ReportPhasePending            NodeReportPhase = "Pending"
	ReportPhaseBlockedByBudget    NodeReportPhase = "BlockedByBudget"
	ReportPhaseDiagnosing         NodeReportPhase = "Diagnosing"
	ReportPhaseCleared            NodeReportPhase = "Cleared"
	ReportPhaseConfirmedUnhealthy NodeReportPhase = "ConfirmedUnhealthy"
	ReportPhaseInconclusive       NodeReportPhase = "Inconclusive"
)

// IsTerminal reports whether the report has reached a final verdict.
func (p NodeReportPhase) IsTerminal() bool {
	return p == ReportPhaseCleared ||
		p == ReportPhaseConfirmedUnhealthy ||
		p == ReportPhaseInconclusive
}

// DiagnosticMetric holds one parsed metric produced by a diagnostic benchmark job.
type DiagnosticMetric struct {
	Name  string `json:"name"`
	Value string `json:"value"`
	Unit  string `json:"unit,omitempty"`
}

// NodeReportSpec describes a suspected or confirmed node fault report.
// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="spec is immutable after creation"
// +kubebuilder:validation:XValidation:rule="self.action != 'Verify' || !self.skipDiagnostic",message="skipDiagnostic cannot be true when action is Verify"
// +kubebuilder:validation:XValidation:rule="self.action != 'Verify' || (!has(self.taskRef) || size(self.taskRef) == 0)",message="taskRef cannot be set when action is Verify"
// +kubebuilder:validation:XValidation:rule="self.action != 'Verify' || self.severity != 'Confirmed'",message="severity cannot be Confirmed when action is Verify"
// +kubebuilder:validation:XValidation:rule="self.action != 'Patrol' || !self.skipDiagnostic",message="skipDiagnostic cannot be true when action is Patrol"
// +kubebuilder:validation:XValidation:rule="self.action != 'Patrol' || (!has(self.taskRef) || size(self.taskRef) == 0)",message="taskRef cannot be set when action is Patrol"
// +kubebuilder:validation:XValidation:rule="self.action != 'Patrol' || self.severity != 'Confirmed'",message="severity cannot be Confirmed when action is Patrol"
// +kubebuilder:validation:XValidation:rule="self.severity == 'Confirmed' || !self.skipDiagnostic",message="skipDiagnostic can only be true when severity is Confirmed"
type NodeReportSpec struct {
	// NodeName is the Kubernetes Node being reported.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern="^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*$"
	NodeName string `json:"nodeName"`

	// Severity controls whether the report requires multi-task aggregation and
	// diagnostic verification (Suspected) or represents a confirmed fault (Confirmed).
	// +kubebuilder:default=Suspected
	// +optional
	Severity NodeReportSeverity `json:"severity,omitempty"`

	// Source identifies who filed the report (e.g. "user", "trainjob", "npd", "dcgm").
	// +kubebuilder:validation:MaxLength=128
	// +optional
	Source string `json:"source,omitempty"`

	// TaskRef identifies the affected workload (e.g. "namespace/traintask") used
	// to count distinct affected tasks before quarantining a suspected node.
	// +kubebuilder:validation:MaxLength=253
	// +optional
	TaskRef string `json:"taskRef,omitempty"`

	// Reason is a short machine-readable fault classification (e.g. "NCCLTimeout", "SlowNode").
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=128
	Reason string `json:"reason"`

	// Evidence carries optional diagnostic details (error line, Xid, etc.).
	// +kubebuilder:validation:MaxLength=2048
	// +optional
	Evidence string `json:"evidence,omitempty"`

	// Action controls whether the report files a new fault (Report), requests
	// post-repair diagnostic verification of an already-quarantined node (Verify),
	// or triggers a proactive low-disruption diagnostic check on a healthy idle node (Patrol).
	// +kubebuilder:default=Report
	// +optional
	Action NodeReportAction `json:"action,omitempty"`

	// SkipDiagnostic skips the active diagnostic benchmark when Severity is Confirmed,
	// immediately applying the permanent unhealthy taint.
	// +kubebuilder:default=false
	// +optional
	SkipDiagnostic bool `json:"skipDiagnostic,omitempty"`
}

// NodeReportStatus records aggregation progress, diagnostic execution, and final verdict.
type NodeReportStatus struct {
	// Phase is the current report lifecycle phase.
	Phase NodeReportPhase `json:"phase,omitempty"`

	// Message explains the current phase or verdict.
	Message string `json:"message,omitempty"`

	// DistinctTasks is the number of distinct tasks that reported this node within
	// the aggregation window.
	DistinctTasks int32 `json:"distinctTasks,omitempty"`

	// DiagnosticJob is the namespace/name of the batch Job verifying the node.
	DiagnosticJob string `json:"diagnosticJob,omitempty"`

	// DiagnosticStartedAt records when the diagnostic container was first
	// observed running so timeout and failure classification can distinguish
	// diagnostics that never started from those that failed during execution.
	DiagnosticStartedAt *metav1.Time `json:"diagnosticStartedAt,omitempty"`

	// Metric holds the benchmark metric parsed from the diagnostic Job.
	//
	// Deprecated: use Metrics instead; Metric mirrors the final element of Metrics
	// and is scheduled for removal in v1beta1.
	Metric *DiagnosticMetric `json:"metric,omitempty"`

	// Metrics holds all benchmark metrics parsed from the diagnostic Job.
	Metrics []DiagnosticMetric `json:"metrics,omitempty"`

	// CompletedAt records when the report reached a terminal phase.
	CompletedAt *metav1.Time `json:"completedAt,omitempty"`

	// ObservedGeneration is the last spec generation reconciled.
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// Conditions are standard Kubernetes conditions.
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Cluster,shortName=nr
// +kubebuilder:printcolumn:name="Node",type=string,JSONPath=`.spec.nodeName`
// +kubebuilder:printcolumn:name="Severity",type=string,JSONPath=`.spec.severity`
// +kubebuilder:printcolumn:name="Reason",type=string,JSONPath=`.spec.reason`
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// NodeReport represents a suspected or confirmed node health incident managed
// by the standalone nodehealth controller.
type NodeReport struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	// +kubebuilder:validation:Required
	Spec   NodeReportSpec   `json:"spec"`
	Status NodeReportStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// NodeReportList contains a list of NodeReport.
type NodeReportList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []NodeReport `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(scheme *runtime.Scheme) error {
		scheme.AddKnownTypes(SchemeGroupVersion, &NodeReport{}, &NodeReportList{})
		return nil
	})
}
