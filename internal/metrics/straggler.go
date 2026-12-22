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
	"sync"

	"github.com/prometheus/client_golang/prometheus"
)

var (
	// StragglerEvaluationsTotal counts peer-group straggler evaluation outcomes.
	StragglerEvaluationsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "nodehealth_straggler_evaluations_total",
		Help: "Total number of peer-group straggler detector evaluations partitioned by result.",
	}, []string{labelResult})

	// StragglerDetectionsTotal counts sustained straggler detections partitioned by telemetry dimension and result.
	StragglerDetectionsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "nodehealth_straggler_detections_total",
		Help: "Total number of sustained straggler detections by telemetry dimension and result.",
	}, []string{"dimension", labelResult})

	// StragglerPeerGroupsActive reports the number of active multi-node workload peer groups evaluated.
	StragglerPeerGroupsActive = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "nodehealth_straggler_peer_groups_active",
		Help: "Current number of active multi-node workload peer groups monitored by nodehealth-straggler.",
	})

	registerStragglerOnce sync.Once
)

// RegisterStraggler registers the straggler detector metrics on reg (or prometheus.DefaultRegisterer when nil).
func RegisterStraggler(reg prometheus.Registerer) {
	if reg == nil {
		reg = prometheus.DefaultRegisterer
	}
	registerStragglerOnce.Do(func() {
		reg.MustRegister(
			StragglerEvaluationsTotal,
			StragglerDetectionsTotal,
			StragglerPeerGroupsActive,
		)
	})
}
