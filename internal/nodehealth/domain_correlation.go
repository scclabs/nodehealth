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
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
)

const (
	maxDomainCorrelationBuckets = 4096
	maxDomainAffectedNodesList  = 16
)

type domainBucketKey struct {
	policy     string
	labelKey   string
	labelValue string
	faultKey   string
}

type domainBucket struct {
	seen         map[string]time.Time
	window       time.Duration
	trippedUntil time.Time
	notifiedAt   time.Time
	lastActivity time.Time
}

// DomainCorrelationDecision summarizes whether a fault on a Node is suppressed
// due to a correlated multi-node incident in the same topology failure domain.
type DomainCorrelationDecision struct {
	Suppressed        bool
	NewlyTripped      bool
	DomainLabel       string
	DomainValue       string
	AffectedNodes     []string
	CooldownRemaining time.Duration
	Message           string
}

// DomainCorrelationTracker detects correlated multi-node fault bursts within a
// shared topology domain (ToR/Leaf switch, rack, NVLink domain, PDU, cooling
// CDU) in O(1) bounded memory so shared infrastructure outages do not exhaust
// cluster-wide QuarantineBudget or drain StandbyFailover reserves.
type DomainCorrelationTracker struct {
	mu      sync.Mutex
	buckets map[domainBucketKey]*domainBucket
}

// NewDomainCorrelationTracker constructs a bounded in-memory DomainCorrelationTracker.
func NewDomainCorrelationTracker() *DomainCorrelationTracker {
	return &DomainCorrelationTracker{
		buckets: make(map[domainBucketKey]*domainBucket),
	}
}

// CheckAndRecord records node as experiencing faultKey in each configured
// topology domain and reports whether quarantine should be suppressed due to a
// correlated domain-wide incident.
func (t *DomainCorrelationTracker) CheckAndRecord(
	policyName string,
	cfg DomainCorrelationConfig,
	node *corev1.Node,
	faultKey string,
	countDomainNodes func(policyName, labelKey, labelVal string) int,
	now time.Time,
) DomainCorrelationDecision {
	if t == nil || node == nil || !cfg.Enabled() || len(node.Labels) == 0 {
		return DomainCorrelationDecision{}
	}
	faultKey = strings.TrimSpace(faultKey)
	if faultKey == "" {
		return DomainCorrelationDecision{}
	}

	window := cfg.Window
	if window <= 0 {
		window = defaultDomainCorrelationWindow
	}
	cooldown := cfg.Cooldown
	if cooldown <= 0 {
		cooldown = defaultDomainCorrelationCooldown
	}

	t.mu.Lock()
	defer t.mu.Unlock()

	if t.buckets == nil {
		t.buckets = make(map[domainBucketKey]*domainBucket)
	}
	if len(t.buckets) >= maxDomainCorrelationBuckets {
		t.pruneExpiredLocked(now)
	}

	var suppressedDecision DomainCorrelationDecision
	for _, labelKey := range cfg.TopologyLabels {
		dec := t.evaluateDomainBucketLocked(policyName, cfg, node, labelKey, faultKey, window, cooldown, countDomainNodes, now)
		if dec.Suppressed && !suppressedDecision.Suppressed {
			suppressedDecision = dec
		}
	}

	return suppressedDecision
}

func (t *DomainCorrelationTracker) evaluateDomainBucketLocked(
	policyName string,
	cfg DomainCorrelationConfig,
	node *corev1.Node,
	labelKey, faultKey string,
	window, cooldown time.Duration,
	countDomainNodes func(policyName, labelKey, labelVal string) int,
	now time.Time,
) DomainCorrelationDecision {
	labelVal := strings.TrimSpace(node.Labels[labelKey])
	if labelVal == "" {
		return DomainCorrelationDecision{}
	}
	bk := domainBucketKey{
		policy:     policyName,
		labelKey:   labelKey,
		labelValue: labelVal,
		faultKey:   faultKey,
	}
	b := t.buckets[bk]
	if b == nil {
		if len(t.buckets) >= maxDomainCorrelationBuckets && !t.evictOldestUntrippedLocked(now) {
			return DomainCorrelationDecision{}
		}
		b = &domainBucket{
			seen:   make(map[string]time.Time, 4),
			window: window,
		}
		t.buckets[bk] = b
	}
	b.window = window
	b.lastActivity = now

	cutoff := now.Add(-window)
	for n, ts := range b.seen {
		if ts.Before(cutoff) {
			delete(b.seen, n)
		}
	}
	b.seen[node.Name] = now

	alreadyTripped := !b.trippedUntil.IsZero() && now.Before(b.trippedUntil)
	if !alreadyTripped && !b.trippedUntil.IsZero() {
		b.trippedUntil = time.Time{}
	}
	affectedCount := len(b.seen)
	thresholdMet := cfg.MinAffectedNodes >= 2 && affectedCount >= cfg.MinAffectedNodes
	if !thresholdMet && cfg.MaxDomainPercent > 0 && affectedCount >= 2 && countDomainNodes != nil {
		domainTotal := countDomainNodes(policyName, labelKey, labelVal)
		if domainTotal > 0 && affectedCount*100 >= domainTotal*cfg.MaxDomainPercent {
			thresholdMet = true
		}
	}
	if !thresholdMet && !alreadyTripped {
		return DomainCorrelationDecision{}
	}

	// Extend suppression window only when the correlated fault threshold is
	// still actively met; otherwise let the existing cooldown expire naturally
	// so a single remaining bad node does not self-perpetuate suppression.
	newlyTripped := false
	if thresholdMet {
		b.trippedUntil = now.Add(cooldown)
		if b.notifiedAt.IsZero() || now.Sub(b.notifiedAt) >= cooldown {
			b.notifiedAt = now
			newlyTripped = true
		}
	}

	nodes := collectSortedNodeNames(b.seen, maxDomainAffectedNodesList)
	rem := max(b.trippedUntil.Sub(now), time.Second)
	return DomainCorrelationDecision{
		Suppressed:        true,
		NewlyTripped:      newlyTripped,
		DomainLabel:       labelKey,
		DomainValue:       labelVal,
		AffectedNodes:     nodes,
		CooldownRemaining: rem,
		Message: fmt.Sprintf(
			"correlated domain fault detected on %s=%s for %s (%d nodes within %s: %s); suppressing quarantine for %s",
			labelKey, labelVal, faultKey, affectedCount, window, strings.Join(nodes, ","), cooldown),
	}
}

// ForgetNode removes nodeName from active domain correlation buckets (e.g. on Node deletion).
func (t *DomainCorrelationTracker) ForgetNode(nodeName string) {
	if t == nil || nodeName == "" {
		return
	}
	now := time.Now()
	t.mu.Lock()
	defer t.mu.Unlock()
	for bk, b := range t.buckets {
		delete(b.seen, nodeName)
		if !b.trippedUntil.IsZero() && !now.Before(b.trippedUntil) {
			b.trippedUntil = time.Time{}
		}
		if len(b.seen) == 0 && b.trippedUntil.IsZero() {
			delete(t.buckets, bk)
		}
	}
}

func (t *DomainCorrelationTracker) pruneExpiredLocked(now time.Time) {
	for bk, b := range t.buckets {
		if !b.trippedUntil.IsZero() && now.Before(b.trippedUntil) {
			continue
		}
		win := b.window
		if win <= 0 {
			win = defaultDomainCorrelationWindow
		}
		if now.Sub(b.lastActivity) > win {
			delete(t.buckets, bk)
		}
	}
}

func (t *DomainCorrelationTracker) evictOldestUntrippedLocked(now time.Time) bool {
	var victimKey domainBucketKey
	var oldest time.Time
	found := false
	for bk, b := range t.buckets {
		if !b.trippedUntil.IsZero() && now.Before(b.trippedUntil) {
			continue
		}
		if !found || b.lastActivity.Before(oldest) {
			victimKey = bk
			oldest = b.lastActivity
			found = true
		}
	}
	if found {
		delete(t.buckets, victimKey)
	}
	return found
}

func collectSortedNodeNames(seen map[string]time.Time, limit int) []string {
	names := make([]string, 0, len(seen))
	for n := range seen {
		names = append(names, n)
	}
	slices.Sort(names)
	if limit > 0 && len(names) > limit {
		return names[:limit]
	}
	return names
}
