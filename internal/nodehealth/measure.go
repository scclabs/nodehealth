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
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"math"
	"slices"
	"strconv"
	"strings"

	nhv1alpha1 "github.com/scclabs/nodehealth/api/v1alpha1"
)

const (
	ncclSummaryLabel = "Avg bus bandwidth"
	defaultNCCLUnit  = "GB/s"
	maxK8sNameLen    = 63
)

// DefaultDiagnosticCommand returns the default benchmark command when
// --diagnostic-command is unset.
func DefaultDiagnosticCommand() []string {
	return []string{"all_reduce_perf -b 8M -e 256M -f 2 -g 1"}
}

// DiagnosticJobName returns a deterministic <=63 char Job name for a NodeReport,
// appending a short SHA-256 suffix when truncation is required so reports sharing
// a long prefix never collide.
func DiagnosticJobName(reportName string) string {
	full := "diag-" + reportName
	if len(full) <= maxK8sNameLen {
		return strings.TrimRight(full, "-")
	}
	sum := sha256.Sum256([]byte(reportName))
	hash := hex.EncodeToString(sum[:])[:6]
	headMax := max(maxK8sNameLen-1-len(hash), 1)
	head := strings.TrimRight(full[:headMax], "-")
	if head == "" {
		head = "diag"
	}
	return head + "-" + hash
}

// ParseDiagnosticMetric extracts the last reported diagnostic measurement (JSON
// metric marker or nccl-tests summary line) from container output.
func ParseDiagnosticMetric(output string) (*nhv1alpha1.DiagnosticMetric, bool) {
	for _, raw := range slices.Backward(strings.Split(output, "\n")) {
		line := strings.TrimSpace(raw)
		if line == "" {
			continue
		}
		if strings.HasPrefix(line, "{") {
			if m, ok := parseJSONMarker(line); ok {
				return m, true
			}
			continue
		}
		if m, ok := parseNCCLSummary(line); ok {
			return m, true
		}
	}
	return nil, false
}

func parseJSONMarker(line string) (*nhv1alpha1.DiagnosticMetric, bool) {
	var envelope struct {
		Metric *struct {
			Name  string `json:"name"`
			Value any    `json:"value"`
			Unit  string `json:"unit"`
		} `json:"metric"`
	}
	if err := json.Unmarshal([]byte(line), &envelope); err != nil || envelope.Metric == nil {
		return nil, false
	}
	if strings.TrimSpace(envelope.Metric.Name) == "" {
		return nil, false
	}
	var valStr string
	switch v := envelope.Metric.Value.(type) {
	case float64:
		if math.IsNaN(v) || math.IsInf(v, 0) {
			return nil, false
		}
		valStr = strconv.FormatFloat(v, 'f', -1, 64)
	case string:
		parsed, ok := ParseFloat(v)
		if !ok {
			return nil, false
		}
		valStr = strconv.FormatFloat(parsed, 'f', -1, 64)
	default:
		return nil, false
	}
	return &nhv1alpha1.DiagnosticMetric{
		Name:  strings.TrimSpace(envelope.Metric.Name),
		Value: valStr,
		Unit:  strings.TrimSpace(envelope.Metric.Unit),
	}, true
}

func parseNCCLSummary(line string) (*nhv1alpha1.DiagnosticMetric, bool) {
	trimmed := strings.TrimSpace(strings.TrimPrefix(line, "#"))
	_, rest, found := strings.Cut(trimmed, ncclSummaryLabel)
	if !found {
		return nil, false
	}
	_, afterColon, ok := strings.Cut(rest, ":")
	if !ok {
		return nil, false
	}
	fields := strings.Fields(afterColon)
	if len(fields) == 0 {
		return nil, false
	}
	val, ok := ParseFloat(fields[0])
	if !ok {
		return nil, false
	}
	return &nhv1alpha1.DiagnosticMetric{
		Name:  "avg-bus-bandwidth",
		Value: strconv.FormatFloat(val, 'f', -1, 64),
		Unit:  defaultNCCLUnit,
	}, true
}

// ParseFloat parses a finite floating-point metric string.
func ParseFloat(s string) (float64, bool) {
	v, err := strconv.ParseFloat(strings.TrimSpace(s), 64)
	if err != nil || math.IsNaN(v) || math.IsInf(v, 0) {
		return 0, false
	}
	return v, true
}
