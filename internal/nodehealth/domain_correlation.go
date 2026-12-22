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
		t.pruneExpiredLocked(now, window)
	}

	var suppressedDecision DomainCorrelationDecision
	for _, labelKey := range cfg.TopologyLabels {
		labelVal := strings.TrimSpace(node.Labels[labelKey])
		if labelVal == "" {
			continue
		}
		bk := domainBucketKey{
			policy:     policyName,
			labelKey:   labelKey,
			labelValue: labelVal,
			faultKey:   faultKey,
		}
		b := t.buckets[bk]
		if b == nil {
			b = &domainBucket{
				seen: make(map[string]time.Time, 4),
			}
			t.buckets[bk] = b
		}
		b.lastActivity = now

		cutoff := now.Add(-window)
		for n, ts := range b.seen {
			if ts.Before(cutoff) {
				delete(b.seen, n)
			}
		}
		b.seen[node.Name] = now

		alreadyTripped := !b.trippedUntil.IsZero() && now.Before(b.trippedUntil)
		affectedCount := len(b.seen)
		trippedNow := alreadyTripped

		if !trippedNow && cfg.MinAffectedNodes >= 2 && affectedCount >= cfg.MinAffectedNodes {
			trippedNow = true
		}
		if !trippedNow && cfg.MaxDomainPercent > 0 && affectedCount >= 2 && countDomainNodes != nil {
			domainTotal := countDomainNodes(policyName, labelKey, labelVal)
			if domainTotal > 0 && affectedCount*100 >= domainTotal*cfg.MaxDomainPercent {
				trippedNow = true
			}
		}

		if !trippedNow {
			continue
		}

		// Extend suppression window while correlated faults keep arriving.
		b.trippedUntil = now.Add(cooldown)
		newlyTripped := b.notifiedAt.IsZero() || now.Sub(b.notifiedAt) >= cooldown
		if newlyTripped {
			b.notifiedAt = now
		}

		if !suppressedDecision.Suppressed {
			nodes := collectSortedNodeNames(b.seen, maxDomainAffectedNodesList)
			rem := max(b.trippedUntil.Sub(now), time.Second)
			suppressedDecision = DomainCorrelationDecision{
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
	}

	return suppressedDecision
}

// ForgetNode removes nodeName from active domain correlation buckets (e.g. on Node deletion).
func (t *DomainCorrelationTracker) ForgetNode(nodeName string) {
	if t == nil || nodeName == "" {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	for bk, b := range t.buckets {
		delete(b.seen, nodeName)
		if len(b.seen) == 0 && b.trippedUntil.IsZero() {
			delete(t.buckets, bk)
		}
	}
}

func (t *DomainCorrelationTracker) pruneExpiredLocked(now time.Time, defaultWin time.Duration) {
	for bk, b := range t.buckets {
		if !b.trippedUntil.IsZero() && now.Before(b.trippedUntil) {
			continue
		}
		if now.Sub(b.lastActivity) > defaultWin {
			delete(t.buckets, bk)
		}
	}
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
