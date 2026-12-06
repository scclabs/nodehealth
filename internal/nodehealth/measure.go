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
	"strconv"
	"strings"

	"k8s.io/apimachinery/pkg/util/validation"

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
	return truncateWithHash("diag-"+reportName, reportName, "diag", true)
}

// DiagnosticJobNameWithUID returns a deterministic <=63 char Job name scoped to
// a specific NodeReport UID, used when a stale completed Job with the base name
// still exists within its TTL window.
func DiagnosticJobNameWithUID(reportName, uid string) string {
	if uid == "" {
		return DiagnosticJobName(reportName)
	}
	shortUID := uid
	if len(shortUID) > 6 {
		shortUID = shortUID[:6]
	}
	return truncateWithHash("diag-"+reportName+"-"+shortUID, reportName+"/"+uid, "diag", true)
}

// SafeLabelValue normalizes s into a valid <=63 character Kubernetes label value,
// appending a deterministic SHA-256 hash suffix if truncation or sanitization is needed.
func SafeLabelValue(s string) string {
	if s != "" && len(validation.IsValidLabelValue(s)) == 0 {
		return s
	}
	var b strings.Builder
	b.Grow(len(s))
	for i := range len(s) {
		c := s[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-' || c == '_' || c == '.' {
			b.WriteByte(c)
		} else {
			b.WriteByte('-')
		}
	}
	sanitized := strings.Trim(b.String(), "-_.")
	return truncateWithHash(sanitized, s, "nh", false)
}

func truncateWithHash(candidate, hashInput, fallbackHead string, allowExact bool) string {
	if allowExact && candidate != "" && len(candidate) <= maxK8sNameLen {
		trimmed := strings.TrimRight(candidate, "-_.")
		if trimmed != "" && len(validation.IsValidLabelValue(trimmed)) == 0 {
			return trimmed
		}
	}
	sum := sha256.Sum256([]byte(hashInput))
	hash := hex.EncodeToString(sum[:])[:6]
	headMax := max(maxK8sNameLen-1-len(hash), 1)
	head := candidate
	if len(head) > headMax {
		head = head[:headMax]
	}
	head = strings.TrimRight(head, "-_.")
	if head == "" {
		head = fallbackHead
	}
	return head + "-" + hash
}

// ParseDiagnosticMetric extracts the last reported diagnostic measurement (JSON
// metric marker or nccl-tests summary line) from container output without
// allocating a slice of all log lines.
func ParseDiagnosticMetric(output string) (*nhv1alpha1.DiagnosticMetric, bool) {
	rem := output
	for rem != "" {
		idx := strings.LastIndexByte(rem, '\n')
		var raw string
		if idx >= 0 {
			raw = rem[idx+1:]
			rem = rem[:idx]
		} else {
			raw = rem
			rem = ""
		}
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
