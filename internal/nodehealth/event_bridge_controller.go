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
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode"

	corev1 "k8s.io/api/core/v1"
	eventsv1 "k8s.io/api/events/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	nhv1alpha1 "github.com/scclabs/nodehealth/api/v1alpha1"
	"github.com/scclabs/nodehealth/internal/metrics"
)

const (
	// SuspectedNodeFaultEventReason is the standardized Kubernetes Warning Event
	// reason emitted by decoupled workload operators (such as scclabs/training)
	// when a node is suspected of hardware or collective-communication faults.
	SuspectedNodeFaultEventReason = "SuspectedNodeFault"

	// SourceEventAnnotation records the namespace/name of the Kubernetes Event
	// that produced a bridged NodeReport.
	SourceEventAnnotation = DefaultAnnotationPrefix + "source-event"

	// SourceEventUIDAnnotation records the UID of the Kubernetes Event that
	// produced a bridged NodeReport.
	SourceEventUIDAnnotation = DefaultAnnotationPrefix + "source-event-uid"

	// DefaultEventBridgeMaxAge is the default maximum age of SuspectedNodeFault
	// Events admitted by EventBridgeReconciler.
	DefaultEventBridgeMaxAge = 30 * time.Minute

	defaultMaxActiveEventReportsPerNode = 16
	defaultEventBridgeSource            = "k8s-event"
	kindNode                            = "Node"
	recentBridgeCreateTTL               = 15 * time.Second
	maxRecentBridgeShardEntries         = 64

	genericEvidenceSourceAnnotation        = "evidence-source"
	legacyTrainingEvidenceSourceAnnotation = "training.scclabs.dev/evidence-source"

	maxNodeNameLen       = 253
	maxReportSourceLen   = 128
	maxReportTaskRefLen  = 253
	maxReportReasonLen   = 128
	maxReportEvidLen     = 2048
	maxEvidenceSourceLen = 128
	maxEventNodePrefix   = 36

	bridgeResultCreated      = "created"
	bridgeResultDeduplicated = "deduplicated"
	bridgeResultSkipped      = "skipped"
	bridgeResultError        = "error"
)

type recentBridgedReport struct {
	name      string
	taskRef   string
	expiresAt time.Time
}

type nodeBridgeShard struct {
	mu     sync.Mutex
	recent map[string][]recentBridgedReport
}

// EventBridgeReconciler watches standardized SuspectedNodeFault Kubernetes
// Warning Events (events.k8s.io/v1) and translates eligible signals into
// Severity=Suspected, Action=Report NodeReports for L2 aggregation and L3
// diagnostic verification. Events are strictly treated as untrusted L2 hints
// and can never escalate directly to Confirmed or SkipDiagnostic.
type EventBridgeReconciler struct {
	client.Client

	// Policies resolves managed node pool membership and effective aggregation thresholds.
	Policies *PolicyStore

	// Shard restricts ingestion to Events targeting nodes owned by this shard.
	Shard ShardConfig

	// UnhealthyTaintKey defaults to DefaultUnhealthyTaintKey.
	UnhealthyTaintKey string

	// SuspectedTaintKey defaults to DefaultSuspectedTaintKey.
	SuspectedTaintKey string

	// AllowControlPlane allows bridging Events targeting control-plane/master nodes.
	AllowControlPlane bool

	// AllowedControllers optionally restricts ingestion to matching Event
	// reportingController (or legacy source.component) values. Empty allows any.
	AllowedControllers []string

	// AllowedKinds optionally restricts ingestion to matching Event regarding.kind
	// values (e.g. TrainTask, Pod). Empty allows any.
	AllowedKinds []string

	// AllowedNamespaces optionally restricts ingestion to matching Event /
	// regarding namespaces. Empty allows any.
	AllowedNamespaces []string

	// MaxEventAge drops SuspectedNodeFault Events older than this duration
	// (<= 0 disables age filtering).
	MaxEventAge time.Duration

	// MaxActiveReportsPerNode caps concurrent non-terminal NodeReports per node
	// created via the event bridge to prevent etcd flooding (defaults to 16).
	MaxActiveReportsPerNode int

	// MaxConcurrentReconciles controls worker concurrency (defaults to 4 when <= 0).
	MaxConcurrentReconciles int

	// UseNodeIndex enables O(1) indexed NodeReport lookups by spec.nodeName.
	// Callers should set this to true when NodeNameIndexField is registered on the Manager.
	UseNodeIndex bool

	// EnableFailover enables writing failover-victim annotations onto bridged
	// NodeReports (also implicitly enabled when VictimTracker is non-nil).
	EnableFailover bool

	// VictimTracker optionally snapshots the active or recently departed primary
	// workload failover ID onto bridged NodeReports at event ingestion time.
	VictimTracker *NodeVictimTracker

	// StableOwnerLabelKeys lists precise top-level workload labels used when
	// deriving a fallback failover ID from SuspectedNodeFault task references.
	StableOwnerLabelKeys []string

	// Now is overridable for tests.
	Now func() time.Time

	// nodeBridgeShards serializes per-node dedup lookup, cache-lag accounting,
	// and NodeReport creation across concurrent workers with bounded memory.
	nodeBridgeShards [256]nodeBridgeShard
}

// Reconcile validates one SuspectedNodeFault Event and creates an idempotent
// Severity=Suspected NodeReport when the target node is eligible.
func (r *EventBridgeReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	if r.Policies == nil {
		return ctrl.Result{}, fmt.Errorf("EventBridgeReconciler Policies store must not be nil")
	}

	var ev eventsv1.Event
	if err := r.Get(ctx, req.NamespacedName, &ev); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	nodeName, ok := r.validateEvent(&ev)
	if !ok {
		return ctrl.Result{}, nil
	}

	var node corev1.Node
	if err := r.Get(ctx, types.NamespacedName{Name: nodeName}, &node); err != nil {
		if apierrors.IsNotFound(err) {
			recordBridgeMetric(bridgeResultSkipped, "node_not_found")
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}

	eff, eligible := r.checkNodeEligibility(&node)
	if !eligible {
		return ctrl.Result{}, nil
	}

	report := buildNodeReportFromEvent(&ev, nodeName)
	r.snapshotFailoverVictim(report, nodeName, ev.Regarding.Kind)

	shard, unlock := r.lockNodeBridge(nodeName)
	defer unlock()

	existing, err := r.listReportsForNode(ctx, nodeName)
	if err != nil {
		return ctrl.Result{}, err
	}

	activeCount, dedupReason := countActiveReportsWithRecent(shard, nodeName, existing, report, r.now())
	if dedupReason != "" {
		recordBridgeMetric(bridgeResultDeduplicated, dedupReason)
		return ctrl.Result{}, nil
	}

	capLimit := max(r.maxActiveReportsPerNode(), effectiveMinDistinctTasks(eff)+2)
	if activeCount >= capLimit {
		recordBridgeMetric(bridgeResultSkipped, "active_cap_reached")
		log.FromContext(ctx).Info("Skipped SuspectedNodeFault Event because active NodeReport cap was reached",
			"node", nodeName, "event", ev.Namespace+"/"+ev.Name, "activeReports", activeCount, "cap", capLimit)
		return ctrl.Result{}, nil
	}

	if err := r.Create(ctx, report); err != nil {
		if apierrors.IsAlreadyExists(err) {
			recordBridgeMetric(bridgeResultDeduplicated, "already_exists")
			return ctrl.Result{}, nil
		}
		recordBridgeMetric(bridgeResultError, "create_failed")
		return ctrl.Result{}, err
	}
	recordRecentBridgeCreate(shard, nodeName, report.Name, report.Spec.TaskRef, r.now())

	recordBridgeMetric(bridgeResultCreated, "created")
	log.FromContext(ctx).Info("Created NodeReport from SuspectedNodeFault Event",
		"node", nodeName, "report", report.Name, "event", ev.Namespace+"/"+ev.Name,
		"source", report.Spec.Source, "reason", report.Spec.Reason, "taskRef", report.Spec.TaskRef)
	return ctrl.Result{}, nil
}

func (r *EventBridgeReconciler) validateEvent(ev *eventsv1.Event) (string, bool) {
	if ev.Reason != SuspectedNodeFaultEventReason || ev.Type != corev1.EventTypeWarning {
		recordBridgeMetric(bridgeResultSkipped, "invalid_event")
		return "", false
	}
	nodeName, ok := extractEventTargetNode(ev)
	if !ok {
		recordBridgeMetric(bridgeResultSkipped, "invalid_event")
		return "", false
	}
	if !r.Shard.OwnsNode(nodeName) {
		return "", false
	}
	if r.MaxEventAge > 0 {
		if observedAt := eventObservedTime(ev); !observedAt.IsZero() && r.now().Sub(observedAt) > r.MaxEventAge {
			recordBridgeMetric(bridgeResultSkipped, "stale_event")
			return "", false
		}
	}
	if len(r.AllowedControllers) > 0 && !slices.Contains(r.AllowedControllers, eventReportingController(ev)) {
		recordBridgeMetric(bridgeResultSkipped, "disallowed_controller")
		return "", false
	}
	if len(r.AllowedKinds) > 0 && !slices.Contains(r.AllowedKinds, strings.TrimSpace(ev.Regarding.Kind)) {
		recordBridgeMetric(bridgeResultSkipped, "disallowed_kind")
		return "", false
	}
	evNS := strings.TrimSpace(ev.Namespace)
	regNS := strings.TrimSpace(ev.Regarding.Namespace)
	if regNS != "" && regNS != evNS {
		recordBridgeMetric(bridgeResultSkipped, "namespace_mismatch")
		return "", false
	}
	if len(r.AllowedNamespaces) > 0 && !slices.Contains(r.AllowedNamespaces, evNS) {
		recordBridgeMetric(bridgeResultSkipped, "disallowed_namespace")
		return "", false
	}
	return nodeName, true
}

func (r *EventBridgeReconciler) checkNodeEligibility(node *corev1.Node) (ResolvedPolicy, bool) {
	if !r.AllowControlPlane && IsControlPlaneNode(node) {
		recordBridgeMetric(bridgeResultSkipped, "control_plane")
		return ResolvedPolicy{}, false
	}
	if IsExemptNode(node) {
		recordBridgeMetric(bridgeResultSkipped, "node_exempt")
		return ResolvedPolicy{}, false
	}
	eff, inPool := r.Policies.ResolveForNode(node)
	if !inPool {
		recordBridgeMetric(bridgeResultSkipped, "out_of_pool")
		return ResolvedPolicy{}, false
	}
	if HasTaint(node, ResolveTaintKey(r.UnhealthyTaintKey, DefaultUnhealthyTaintKey)) {
		recordBridgeMetric(bridgeResultSkipped, "already_unhealthy")
		return ResolvedPolicy{}, false
	}
	if HasTaint(node, ResolveTaintKey(r.SuspectedTaintKey, DefaultSuspectedTaintKey)) && NeedsManualIntervention(node) {
		recordBridgeMetric(bridgeResultSkipped, "manual_intervention")
		return ResolvedPolicy{}, false
	}
	return eff, true
}

func (r *EventBridgeReconciler) listReportsForNode(ctx context.Context, nodeName string) ([]nhv1alpha1.NodeReport, error) {
	var list nhv1alpha1.NodeReportList
	if r.UseNodeIndex {
		if err := r.List(ctx, &list, client.MatchingFields{NodeNameIndexField: nodeName}); err != nil {
			return nil, err
		}
		return list.Items, nil
	}
	if err := r.List(ctx, &list); err != nil {
		return nil, err
	}
	out := make([]nhv1alpha1.NodeReport, 0, len(list.Items))
	for i := range list.Items {
		if list.Items[i].Spec.NodeName == nodeName {
			out = append(out, list.Items[i])
		}
	}
	return out, nil
}

func (r *EventBridgeReconciler) lockNodeBridge(nodeName string) (*nodeBridgeShard, func()) {
	shard := &r.nodeBridgeShards[fnv32a(nodeName)%uint32(len(r.nodeBridgeShards))]
	shard.mu.Lock()
	return shard, shard.mu.Unlock
}

// countActiveReportsWithRecent merges informer-cached NodeReports with recently created
// in-flight reports not yet reflected in the watch cache, preventing burst Event floods
// from overshooting MaxActiveReportsPerNode or bypassing per-task deduplication.
func countActiveReportsWithRecent(
	shard *nodeBridgeShard,
	nodeName string,
	existing []nhv1alpha1.NodeReport,
	incoming *nhv1alpha1.NodeReport,
	now time.Time,
) (int, string) {
	seenNames := make(map[string]struct{}, len(existing))
	activeCount := 0
	for i := range existing {
		item := &existing[i]
		seenNames[item.Name] = struct{}{}
		if item.Name == incoming.Name {
			return 0, "already_exists"
		}
		if isNonFaultAction(item.Spec.Action) ||
			item.Status.Phase.IsTerminal() ||
			!item.DeletionTimestamp.IsZero() {
			continue
		}
		activeCount++
		if strings.TrimSpace(item.Spec.TaskRef) == incoming.Spec.TaskRef {
			return 0, "active_task_report"
		}
	}
	if shard == nil || len(shard.recent) == 0 {
		return activeCount, ""
	}
	pending := shard.recent[nodeName]
	if len(pending) == 0 {
		return activeCount, ""
	}
	kept := pending[:0]
	dedupReason := ""
	for _, rec := range pending {
		if !now.Before(rec.expiresAt) {
			continue
		}
		if _, inCache := seenNames[rec.name]; inCache {
			continue
		}
		kept = append(kept, rec)
		if dedupReason == "" {
			if rec.name == incoming.Name {
				dedupReason = "already_exists"
			} else if rec.taskRef == incoming.Spec.TaskRef {
				dedupReason = "active_task_report"
			}
		}
		activeCount++
	}
	if len(kept) == 0 {
		delete(shard.recent, nodeName)
	} else {
		shard.recent[nodeName] = kept
	}
	if dedupReason != "" {
		return 0, dedupReason
	}
	return activeCount, ""
}

func recordRecentBridgeCreate(shard *nodeBridgeShard, nodeName, reportName, taskRef string, now time.Time) {
	if shard == nil || nodeName == "" || reportName == "" {
		return
	}
	if shard.recent == nil {
		shard.recent = make(map[string][]recentBridgedReport, 4)
	}
	if len(shard.recent) >= maxRecentBridgeShardEntries {
		for n, list := range shard.recent {
			alive := list[:0]
			for _, rec := range list {
				if now.Before(rec.expiresAt) {
					alive = append(alive, rec)
				}
			}
			if len(alive) == 0 {
				delete(shard.recent, n)
			} else {
				shard.recent[n] = alive
			}
		}
	}
	shard.recent[nodeName] = append(shard.recent[nodeName], recentBridgedReport{
		name:      reportName,
		taskRef:   strings.TrimSpace(taskRef),
		expiresAt: now.Add(recentBridgeCreateTTL),
	})
}

func (r *EventBridgeReconciler) maxActiveReportsPerNode() int {
	if r.MaxActiveReportsPerNode > 0 {
		return r.MaxActiveReportsPerNode
	}
	return defaultMaxActiveEventReportsPerNode
}

func (r *EventBridgeReconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

func (r *EventBridgeReconciler) failoverEnabled() bool {
	return r.EnableFailover || r.VictimTracker != nil
}

func (r *EventBridgeReconciler) snapshotFailoverVictim(report *nhv1alpha1.NodeReport, nodeName, regardingKind string) {
	if report == nil || !r.failoverEnabled() {
		return
	}
	var victimID string
	if r.VictimTracker != nil {
		if id, ok := r.VictimTracker.VictimForNode(nodeName, r.now()); ok && id != "" {
			victimID = id
		}
	}
	if victimID == "" && report.Spec.TaskRef != "" {
		victimID = DeriveFailoverIDFromTaskRefWithKind(report.Spec.TaskRef, regardingKind, r.StableOwnerLabelKeys)
	}
	if victimID == "" {
		return
	}
	if report.Annotations == nil {
		report.Annotations = make(map[string]string, 1)
	}
	report.Annotations[FailoverVictimAnnotation] = victimID
}

// EventBridgePredicate admits only newly observed Warning SuspectedNodeFault
// Events targeting a valid Node owned by this shard. Subsequent Series updates
// on the same Event object are ignored to avoid unnecessary requeues.
func (r *EventBridgeReconciler) EventBridgePredicate() predicate.Funcs {
	return predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool {
			ev, ok := e.Object.(*eventsv1.Event)
			if !ok || ev.Reason != SuspectedNodeFaultEventReason || ev.Type != corev1.EventTypeWarning {
				return false
			}
			nodeName, ok := extractEventTargetNode(ev)
			return ok && r.Shard.OwnsNode(nodeName)
		},
		UpdateFunc:  func(event.UpdateEvent) bool { return false },
		DeleteFunc:  func(event.DeleteEvent) bool { return false },
		GenericFunc: func(event.GenericEvent) bool { return false },
	}
}

// SetupWithManager registers EventBridgeReconciler on mgr.
func (r *EventBridgeReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if r.Policies == nil {
		return fmt.Errorf("EventBridgeReconciler Policies store must not be nil")
	}
	maxConc := r.MaxConcurrentReconciles
	if maxConc <= 0 {
		maxConc = 4
	}
	return ctrl.NewControllerManagedBy(mgr).
		For(&eventsv1.Event{}, builder.WithPredicates(r.EventBridgePredicate())).
		WithOptions(controller.Options{
			MaxConcurrentReconciles: maxConc,
			RateLimiter:             DefaultControllerRateLimiter(),
		}).
		Named("nodehealth-event-bridge").
		Complete(r)
}

// EventBridgeReportName returns a deterministic <=63 char DNS-1123 NodeReport
// name derived from nodeName and dedupKey.
func EventBridgeReportName(nodeName, dedupKey string) string {
	var b strings.Builder
	b.Grow(min(len(nodeName), maxEventNodePrefix))
	for i := range len(nodeName) {
		if b.Len() >= maxEventNodePrefix {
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
	sum := sha256.Sum256([]byte(dedupKey))
	hash := hex.EncodeToString(sum[:])[:12]
	return "ev-" + prefix + "-" + hash
}

func buildNodeReportFromEvent(ev *eventsv1.Event, nodeName string) *nhv1alpha1.NodeReport {
	parsedReason, parsedSource := parseSuspectedFaultNote(ev.Note)

	source := eventReportingController(ev)
	if source == "" {
		source = parsedSource
	}
	if source == "" {
		source = defaultEventBridgeSource
	}
	source = sanitizeSingleLine(source, maxReportSourceLen)
	if source == "" {
		source = defaultEventBridgeSource
	}

	reason := sanitizeSingleLine(parsedReason, maxReportReasonLen)
	if reason == "" {
		reason = SuspectedNodeFaultEventReason
	}

	taskRef := extractEventTaskRef(ev)

	evidence := sanitizeEvidence(ev.Note, maxReportEvidLen)
	if evidence == "" {
		evidence = sanitizeEvidence(
			fmt.Sprintf("Event %s/%s (%s) reported by %s", ev.Namespace, ev.Name, ev.Reason, source),
			maxReportEvidLen,
		)
	}

	annotations := map[string]string{
		SourceEventAnnotation: ev.Namespace + "/" + ev.Name,
	}
	if ev.UID != "" {
		annotations[SourceEventUIDAnnotation] = string(ev.UID)
	}
	if evSrc := extractEventEvidenceSource(ev); evSrc != "" {
		annotations[EvidenceSourceAnnotation] = evSrc
	}

	return &nhv1alpha1.NodeReport{
		Name:        EventBridgeReportName(nodeName, eventDedupKey(ev)),
		Annotations: annotations,
		Spec: nhv1alpha1.NodeReportSpec{
			NodeName:       nodeName,
			Severity:       nhv1alpha1.SeveritySuspected,
			Action:         nhv1alpha1.ActionReport,
			SkipDiagnostic: false,
			Source:         source,
			TaskRef:        taskRef,
			Reason:         reason,
			Evidence:       evidence,
		},
	}
}

func extractEventTargetNode(ev *eventsv1.Event) (string, bool) {
	if ev == nil {
		return "", false
	}
	var candidate string
	switch {
	case ev.Related != nil:
		if ev.Related.Kind != kindNode || ev.Related.Namespace != "" ||
			(ev.Related.APIVersion != "" && ev.Related.APIVersion != "v1") {
			return "", false
		}
		candidate = strings.TrimSpace(ev.Related.Name)
	case ev.Regarding.Kind == kindNode && ev.Regarding.Namespace == "" &&
		(ev.Regarding.APIVersion == "" || ev.Regarding.APIVersion == "v1"):
		candidate = strings.TrimSpace(ev.Regarding.Name)
	default:
		return "", false
	}
	if candidate == "" || len(candidate) > maxNodeNameLen || len(validation.IsDNS1123Subdomain(candidate)) > 0 {
		return "", false
	}
	return candidate, true
}

func extractEventEvidenceSource(ev *eventsv1.Event) string {
	if ev == nil || len(ev.Annotations) == 0 {
		return ""
	}
	for _, key := range []string{
		EvidenceSourceAnnotation,
		genericEvidenceSourceAnnotation,
		legacyTrainingEvidenceSourceAnnotation,
	} {
		if raw := strings.TrimSpace(ev.Annotations[key]); raw != "" {
			return sanitizeSingleLine(raw, maxEvidenceSourceLen)
		}
	}
	return ""
}

func extractEventTaskRef(ev *eventsv1.Event) string {
	if ev == nil {
		return ""
	}
	name := strings.TrimSpace(ev.Regarding.Name)
	kind := strings.TrimSpace(ev.Regarding.Kind)
	if name == "" || kind == kindNode {
		return ""
	}
	evNS := strings.TrimSpace(ev.Namespace)
	regNS := strings.TrimSpace(ev.Regarding.Namespace)
	// Strip '/' from name/kind so a tenant cannot forge an arbitrary namespace
	// prefix in Spec.TaskRef when regarding.namespace is omitted.
	safeName := strings.ReplaceAll(name, "/", "_")
	safeKind := strings.ReplaceAll(strings.ToLower(kind), "/", "_")
	var ref string
	switch {
	case regNS != "" && evNS != "":
		// Always bind to the RBAC-enforced Event namespace (validated equal above).
		ref = evNS + "/" + safeName
	case evNS != "":
		if safeKind != "" {
			ref = evNS + "/" + safeKind + ":" + safeName
		} else {
			ref = evNS + "/" + safeName
		}
	case safeKind != "":
		ref = safeKind + "/" + safeName
	default:
		ref = safeName
	}
	return sanitizeSingleLine(ref, maxReportTaskRefLen)
}

func eventReportingController(ev *eventsv1.Event) string {
	if ev == nil {
		return ""
	}
	if c := strings.TrimSpace(ev.ReportingController); c != "" {
		return c
	}
	return strings.TrimSpace(ev.DeprecatedSource.Component)
}

func eventObservedTime(ev *eventsv1.Event) time.Time {
	if ev == nil {
		return time.Time{}
	}
	if ev.Series != nil && !ev.Series.LastObservedTime.IsZero() {
		return ev.Series.LastObservedTime.Time
	}
	if !ev.EventTime.IsZero() {
		return ev.EventTime.Time
	}
	if !ev.DeprecatedLastTimestamp.IsZero() {
		return ev.DeprecatedLastTimestamp.Time
	}
	return ev.CreationTimestamp.Time
}

func eventDedupKey(ev *eventsv1.Event) string {
	if ev.UID != "" {
		return "uid/" + string(ev.UID)
	}
	return "ref/" + ev.Namespace + "/" + ev.Name
}

// parseSuspectedFaultNote extracts optional structured reason= and source= fields
// from notes formatted as "node=<n> source=<s> reason=<r> ...: <evidence>"
// (as emitted by scclabs/training). Unstructured freeform notes return empty strings.
func parseSuspectedFaultNote(note string) (reason, source string) {
	trimmed := strings.TrimSpace(note)
	if trimmed == "" {
		return "", ""
	}
	header, _, hasColon := strings.Cut(trimmed, ": ")
	if !hasColon {
		header = trimmed
	}
	fields := strings.Fields(header)
	if len(fields) == 0 {
		return "", ""
	}
	for _, tok := range fields {
		k, v, ok := strings.Cut(tok, "=")
		if !ok || !isHeaderKey(k) || v == "" {
			return "", ""
		}
		switch k {
		case "reason":
			reason = v
		case "source":
			source = v
		}
	}
	return reason, source
}

func isHeaderKey(k string) bool {
	if k == "" {
		return false
	}
	for i := range len(k) {
		c := k[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' || c == '-' {
			continue
		}
		return false
	}
	return true
}

func sanitizeSingleLine(raw string, maxRunes int) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || maxRunes <= 0 {
		return ""
	}
	var b strings.Builder
	b.Grow(min(len(trimmed), maxRunes))
	count := 0
	for _, r := range trimmed {
		if unicode.IsControl(r) || unicode.IsSpace(r) {
			continue
		}
		if count >= maxRunes {
			break
		}
		b.WriteRune(r)
		count++
	}
	return b.String()
}

func sanitizeEvidence(raw string, maxRunes int) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || maxRunes <= 0 {
		return ""
	}
	var b strings.Builder
	b.Grow(min(len(trimmed), maxRunes))
	count := 0
	prevSpace := false
	for _, r := range trimmed {
		if unicode.IsControl(r) {
			if !prevSpace && count > 0 {
				if count >= maxRunes {
					break
				}
				b.WriteByte(' ')
				count++
				prevSpace = true
			}
			continue
		}
		if count >= maxRunes {
			break
		}
		b.WriteRune(r)
		count++
		prevSpace = r == ' '
	}
	return strings.TrimSpace(b.String())
}

func recordBridgeMetric(result, reason string) {
	metrics.EventBridgeEventsTotal.WithLabelValues(result, reason).Inc()
}
