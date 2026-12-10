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

package metrics

import (
	"fmt"
	"sync"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
)

func counterValue(t *testing.T, c prometheus.Counter) float64 {
	t.Helper()
	var m dto.Metric
	if err := c.Write(&m); err != nil {
		t.Fatalf("read prometheus counter: %v", err)
	}
	return m.GetCounter().GetValue()
}

func TestNormalizeReasonAllowlist(t *testing.T) {
	allowlist := []string{
		"GPUXidError",
		"RDMALinkDown",
		"GPUHealthy",
		"NCCLTimeout",
		"SlowNode",
		"HardwareFault",
		"GPUMemoryError",
		"recovered",
		"verified",
		"other",
	}

	n := newReasonNormalizer()
	for _, reason := range allowlist {
		if got := n.normalize(reason); got != reason {
			t.Errorf("normalize(%q) = %q, want %q", reason, got, reason)
		}
	}

	if got := n.normalize(""); got != ReasonOther {
		t.Errorf("normalize(\"\") = %q, want %q", got, ReasonOther)
	}
	if got := n.normalize("   "); got != ReasonOther {
		t.Errorf("normalize(\"   \") = %q, want %q", got, ReasonOther)
	}
}

func TestNormalizeReasonDynamicCap(t *testing.T) {
	n := newReasonNormalizer()
	unique := make(map[string]struct{})

	// First record all built-in allowlist values.
	for reason := range builtinAllowedReasons {
		unique[n.normalize(reason)] = struct{}{}
	}

	// Feed 200 distinct dynamic reasons.
	const totalDynamic = 200
	overflowCount := 0
	for i := range totalDynamic {
		reason := fmt.Sprintf("DynamicReason-%03d", i)
		got := n.normalize(reason)
		unique[got] = struct{}{}
		if i < maxDynamicReasons {
			if got != reason {
				t.Fatalf("dynamic reason %d (%q) = %q, want %q", i, reason, got, reason)
			}
		} else {
			if got != ReasonOther {
				t.Fatalf("overflow reason %d (%q) = %q, want %q", i, reason, got, ReasonOther)
			}
			overflowCount++
		}
	}

	if overflowCount != totalDynamic-maxDynamicReasons {
		t.Fatalf("overflowCount = %d, want %d", overflowCount, totalDynamic-maxDynamicReasons)
	}

	maxUnique := len(builtinAllowedReasons) + maxDynamicReasons
	if len(unique) > maxUnique {
		t.Fatalf("unique normalized reasons = %d, exceeds bound %d", len(unique), maxUnique)
	}

	// Previously admitted dynamic reasons remain admitted.
	if got := n.normalize("DynamicReason-000"); got != "DynamicReason-000" {
		t.Errorf("previously admitted reason = %q, want %q", got, "DynamicReason-000")
	}

	// Built-in allowlist reasons continue to pass through even when dynamic cap is saturated.
	if got := n.normalize("GPUXidError"); got != "GPUXidError" {
		t.Errorf("allowlisted reason after saturation = %q, want %q", got, "GPUXidError")
	}
}

func TestNormalizeReasonConcurrent(t *testing.T) {
	n := newReasonNormalizer()
	const (
		goroutines = 8
		perWorker  = 50
	)

	var (
		wg     sync.WaitGroup
		mu     sync.Mutex
		unique = make(map[string]struct{})
	)
	for g := range goroutines {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := range perWorker {
				got := n.normalize(fmt.Sprintf("Worker-%d-Reason-%d", worker, i))
				mu.Lock()
				unique[got] = struct{}{}
				mu.Unlock()
			}
		}(g)
	}
	wg.Wait()

	// At most maxDynamicReasons distinct dynamic values plus "other".
	if len(unique) > maxDynamicReasons+1 {
		t.Fatalf("concurrent unique values = %d, exceeds bound %d", len(unique), maxDynamicReasons+1)
	}
}

func TestRecordQuarantineAction(t *testing.T) {
	allowCounter := QuarantineActionsTotal.WithLabelValues("L1", "quarantine", "GPUXidError", "false")
	beforeAllow := counterValue(t, allowCounter)
	RecordQuarantineAction("L1", "quarantine", "GPUXidError", false)
	afterAllow := counterValue(t, allowCounter)
	if afterAllow-beforeAllow != 1 {
		t.Fatalf("expected counter delta 1 for allowlisted reason, got %v", afterAllow-beforeAllow)
	}

	dryRunCounter := QuarantineActionsTotal.WithLabelValues("L2", "suspect", ReasonOther, "true")
	beforeDryRun := counterValue(t, dryRunCounter)
	RecordQuarantineAction("L2", "suspect", "", true)
	afterDryRun := counterValue(t, dryRunCounter)
	if afterDryRun-beforeDryRun != 1 {
		t.Fatalf("expected counter delta 1 for empty reason mapped to other, got %v", afterDryRun-beforeDryRun)
	}

	// Verify exported NormalizeReason respects the cap on the default normalizer.
	seen := make(map[string]struct{})
	for i := range 200 {
		seen[NormalizeReason(fmt.Sprintf("ExportedRandomReason-%03d", i))] = struct{}{}
	}
	if len(seen) > maxDynamicReasons+1 {
		t.Fatalf("exported NormalizeReason produced %d unique values, exceeds bound %d", len(seen), maxDynamicReasons+1)
	}
	if _, hasOther := seen[ReasonOther]; !hasOther {
		t.Fatal("expected overflow reasons to map to \"other\"")
	}
}
