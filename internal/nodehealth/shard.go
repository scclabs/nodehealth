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
	"time"

	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

const (
	defaultRateLimiterBaseDelay = 100 * time.Millisecond
	defaultRateLimiterMaxDelay  = 5 * time.Minute
)

// ShardConfig configures deterministic hash-based horizontal sharding across
// multiple active-active controller instances. When Count <= 1, sharding is
// disabled and every node is owned.
type ShardConfig struct {
	ID    int
	Count int
}

// Validate checks that ShardConfig has valid bounds (Count >= 1, 0 <= ID < Count).
func (s ShardConfig) Validate() error {
	if s.Count <= 0 {
		return fmt.Errorf("shard-count=%d must be >= 1", s.Count)
	}
	if s.ID < 0 || s.ID >= s.Count {
		return fmt.Errorf("shard-id=%d must be in range [0, %d)", s.ID, s.Count)
	}
	return nil
}

// Enabled reports whether deterministic horizontal sharding is active (Count > 1).
func (s ShardConfig) Enabled() bool {
	return s.Count > 1
}

// OwnsNode reports whether nodeName maps to this shard using zero-allocation FNV-1a.
func (s ShardConfig) OwnsNode(nodeName string) bool {
	if s.Count <= 1 {
		return true
	}
	return int(fnv32a(nodeName)%uint32(s.Count)) == s.ID
}

// DefaultControllerRateLimiter returns an exponential failure backoff rate
// limiter (100ms -> 5m) that protects the API server during outage storms.
func DefaultControllerRateLimiter() workqueue.TypedRateLimiter[reconcile.Request] {
	return workqueue.NewTypedItemExponentialFailureRateLimiter[reconcile.Request](
		defaultRateLimiterBaseDelay,
		defaultRateLimiterMaxDelay,
	)
}

// hashWatchedLabels computes a zero-allocation 64-bit FNV-1a digest over only
// the label keys referenced by active policies and control-plane guards.
func hashWatchedLabels(nodeLabels map[string]string, keys []string) uint64 {
	const (
		offset64 = uint64(14695981039346656037)
		prime64  = uint64(1099511628211)
	)
	h := offset64
	for _, k := range keys {
		v, ok := nodeLabels[k]
		if !ok {
			h ^= 0xfe
			h *= prime64
			continue
		}
		h ^= 0xff
		h *= prime64
		for i := range len(v) {
			h ^= uint64(v[i])
			h *= prime64
		}
		h ^= 0x00
		h *= prime64
	}
	return h
}
