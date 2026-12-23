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
	"fmt"
	"math"
	"path"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/util/validation"

	nhv1alpha1 "github.com/scclabs/nodehealth/api/v1alpha1"
)

const (
	// MetricOperatorGTE requires the measured metric to be >= threshold (e.g. bandwidth).
	MetricOperatorGTE = "gte"

	// MetricOperatorLTE requires the measured metric to be <= threshold (e.g. latency, error count).
	MetricOperatorLTE = "lte"

	// MetricOperatorEQ requires the measured metric to equal threshold (within floating-point epsilon).
	MetricOperatorEQ = "eq"

	// DefaultTmpSizeLimit is the default /tmp EmptyDir size limit mounted in diagnostic Jobs.
	DefaultTmpSizeLimit = "256Mi"

	ncclSummaryLabel  = "Avg bus bandwidth"
	streamTriadPrefix = "Triad:"
	defaultNCCLUnit   = "GB/s"
	maxK8sNameLen     = 63
	maxMetricNameLen  = 64
	maxMetricUnitLen  = 32
	maxParsedMetrics  = 64
	floatEqEpsilon    = 1e-9
)

// SanitizeMetricField strips non-printable ASCII and control characters
// (< 0x20 or >= 0x7f, including \r, \n, and \x1b), trims surrounding
// whitespace, and truncates the result to at most maxLen bytes.
func SanitizeMetricField(s string, maxLen int) string {
	if maxLen <= 0 {
		return ""
	}
	var b strings.Builder
	b.Grow(min(len(s), maxLen))
	for i := range len(s) {
		c := s[i]
		if c >= 0x20 && c < 0x7f {
			b.WriteByte(c)
		}
	}
	out := strings.TrimSpace(b.String())
	if len(out) > maxLen {
		out = strings.TrimSpace(out[:maxLen])
	}
	return out
}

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

// FormatReportName builds a valid <=63 character DNS-1123 NodeReport name from
// prefix, nodeName, and suffix while always preserving suffix (e.g. a timestamp)
// even when nodeName is long, appending a deterministic hash when truncated.
func FormatReportName(prefix, nodeName, suffix string) string {
	var b strings.Builder
	b.Grow(len(nodeName))
	for i := range len(nodeName) {
		c := nodeName[i]
		if (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '-' {
			b.WriteByte(c)
		} else if c >= 'A' && c <= 'Z' {
			b.WriteByte(c + ('a' - 'A'))
		} else {
			b.WriteByte('-')
		}
	}
	nodePart := strings.Trim(b.String(), "-")
	if nodePart == "" {
		nodePart = "node"
	}
	suffix = strings.Trim(strings.ToLower(suffix), "-")
	prefix = strings.Trim(strings.ToLower(prefix), "-")

	var full string
	switch {
	case prefix != "" && suffix != "":
		full = prefix + "-" + nodePart + "-" + suffix
	case prefix != "":
		full = prefix + "-" + nodePart
	case suffix != "":
		full = nodePart + "-" + suffix
	default:
		full = nodePart
	}
	if len(full) <= maxK8sNameLen {
		return full
	}

	// Preserve prefix and suffix; truncate nodePart and insert a 6-char hash
	// so distinct long node names never collide and timestamps are never lost.
	sum := sha256.Sum256([]byte(prefix + "/" + nodeName + "/" + suffix))
	hash := hex.EncodeToString(sum[:])[:6]

	tail := hash
	if suffix != "" {
		tail = hash + "-" + suffix
	}
	headPrefix := ""
	if prefix != "" {
		headPrefix = prefix + "-"
	}
	avail := maxK8sNameLen - len(headPrefix) - 1 - len(tail)
	if avail <= 0 {
		out := headPrefix + tail
		if len(out) > maxK8sNameLen {
			out = out[len(out)-maxK8sNameLen:]
		}
		return strings.Trim(out, "-")
	}
	headNode := nodePart
	if len(headNode) > avail {
		headNode = headNode[:avail]
	}
	headNode = strings.TrimRight(headNode, "-")
	if headNode == "" {
		return headPrefix + tail
	}
	return headPrefix + headNode + "-" + tail
}

// ValidateDiagnosticImage checks that image is a non-empty, well-formed
// container image reference free of whitespace, control characters, and ".."
// path traversal segments.
func ValidateDiagnosticImage(image string) error {
	trimmed := strings.TrimSpace(image)
	if trimmed == "" {
		return fmt.Errorf("diagnostic image must not be empty")
	}
	if trimmed != image {
		return fmt.Errorf("diagnostic image %q must not have leading or trailing whitespace", image)
	}
	for i := range len(trimmed) {
		c := trimmed[i]
		if c <= 0x20 || c >= 0x7f {
			return fmt.Errorf("diagnostic image %q contains invalid whitespace or control character", image)
		}
	}
	for seg := range strings.SplitSeq(trimmed, "/") {
		if seg == ".." {
			return fmt.Errorf("diagnostic image %q must not contain '..' path segments", image)
		}
	}
	return nil
}

// MatchesAllowedImagePrefix reports whether image matches at least one prefix
// in prefixes using boundary-safe registry/repository matching. A prefix not
// ending in '/', ':', or '@' only matches if the following character in image
// is '/', ':', '@' or end-of-string, preventing subdomain/repo prefix confusion
// (e.g. "ghcr.io/scclabs" will NOT match "ghcr.io/scclabs-evil/img:v1").
func MatchesAllowedImagePrefix(image string, prefixes []string) bool {
	if err := ValidateDiagnosticImage(image); err != nil {
		return false
	}
	for _, rawPrefix := range prefixes {
		p := strings.TrimSpace(rawPrefix)
		if p == "" || !strings.HasPrefix(image, p) {
			continue
		}
		if len(image) == len(p) {
			return true
		}
		last := p[len(p)-1]
		if last == '/' || last == ':' || last == '@' {
			return true
		}
		// If the prefix already pins a specific tag (':' after the last '/'
		// without an '@'), forbid appending '@sha256:...' or '/...' because
		// container runtimes ignore the tag when a digest is appended.
		lastSlash := strings.LastIndexByte(p, '/')
		if lastColon := strings.LastIndexByte(p, ':'); lastColon > lastSlash && !strings.Contains(p[lastSlash+1:], "@") {
			continue
		}
		next := image[len(p)]
		switch next {
		case '/', '@':
			return true
		case ':':
			// For unqualified prefixes without '/', reject "prefix:port/repo"
			// because OCI/containerd parses the first segment with ':' as a
			// registry host:port rather than a repository tag.
			if lastSlash < 0 && strings.ContainsRune(image[len(p)+1:], '/') {
				continue
			}
			return true
		}
	}
	return false
}

// ValidateDiagnosticHostPath checks that p is a clean, non-root absolute path
// free of whitespace, control characters, and traversal segments.
func ValidateDiagnosticHostPath(p string) error {
	trimmed := strings.TrimSpace(p)
	if trimmed == "" {
		return fmt.Errorf("diagnostic hostPath must not be empty")
	}
	if trimmed != p {
		return fmt.Errorf("diagnostic hostPath %q must not have leading or trailing whitespace", p)
	}
	for i := range len(trimmed) {
		c := trimmed[i]
		if c <= 0x20 || c >= 0x7f {
			return fmt.Errorf("diagnostic hostPath %q contains invalid whitespace or control character", p)
		}
	}
	if !strings.HasPrefix(trimmed, "/") {
		return fmt.Errorf("diagnostic hostPath %q must be an absolute path", p)
	}
	cleaned := path.Clean(trimmed)
	if cleaned == "/" {
		return fmt.Errorf("diagnostic hostPath %q must not be the root directory", p)
	}
	if cleaned != trimmed {
		return fmt.Errorf("diagnostic hostPath %q must be a clean canonical path (got %q)", p, cleaned)
	}
	return nil
}

// ValidateAllowedHostPathPrefix validates one --allowed-diagnostic-hostpath-prefixes
// entry, allowing an optional trailing '/' on non-root canonical paths.
func ValidateAllowedHostPathPrefix(prefix string) error {
	trimmed := strings.TrimSpace(prefix)
	if trimmed == "" {
		return fmt.Errorf("allowed diagnostic hostPath prefix must not be empty")
	}
	if len(trimmed) > 1 && strings.HasSuffix(trimmed, "/") {
		trimmed = strings.TrimSuffix(trimmed, "/")
	}
	return ValidateDiagnosticHostPath(trimmed)
}

// MatchesAllowedHostPathPrefix reports whether target is a valid diagnostic
// hostPath matching at least one prefix in prefixes along directory boundaries
// (so "/mnt/diag" never matches "/mnt/diag-secret").
func MatchesAllowedHostPathPrefix(target string, prefixes []string) bool {
	if err := ValidateDiagnosticHostPath(target); err != nil {
		return false
	}
	for _, rawPrefix := range prefixes {
		p := strings.TrimSpace(rawPrefix)
		if len(p) > 1 && strings.HasSuffix(p, "/") {
			p = strings.TrimSuffix(p, "/")
		}
		if err := ValidateDiagnosticHostPath(p); err != nil {
			continue
		}
		if target == p || strings.HasPrefix(target, p+"/") {
			return true
		}
	}
	return false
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
	name := SanitizeMetricField(envelope.Metric.Name, maxMetricNameLen)
	if name == "" {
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
		Name:  name,
		Value: valStr,
		Unit:  SanitizeMetricField(envelope.Metric.Unit, maxMetricUnitLen),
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

func parseSTREAMTriad(line string) (*nhv1alpha1.DiagnosticMetric, bool) {
	rest, ok := strings.CutPrefix(line, streamTriadPrefix)
	if !ok {
		return nil, false
	}
	fields := strings.Fields(rest)
	if len(fields) == 0 {
		return nil, false
	}
	mbps, ok := ParseFloat(fields[0])
	if !ok || mbps < 0 {
		return nil, false
	}
	// STREAM prints Triad rate in MB/s; convert to GB/s (1e3 MB/s) to match host_mem_bw_gbps.
	gbps := math.Round(mbps/10.0) / 100.0
	return &nhv1alpha1.DiagnosticMetric{
		Name:  "host_mem_bw_gbps",
		Value: strconv.FormatFloat(gbps, 'f', -1, 64),
		Unit:  defaultNCCLUnit,
	}, true
}

// ParseAllDiagnosticMetrics extracts all reported diagnostic measurements (JSON
// metric markers, nccl-tests summary lines, or STREAM Triad lines) from container
// output in chronological order, capping the returned slice to the last
// maxParsedMetrics entries to bound etcd status size.
func ParseAllDiagnosticMetrics(output string) []nhv1alpha1.DiagnosticMetric {
	var metrics []nhv1alpha1.DiagnosticMetric
	rem := output
	for rem != "" {
		idx := strings.IndexByte(rem, '\n')
		var raw string
		if idx >= 0 {
			raw = rem[:idx]
			rem = rem[idx+1:]
		} else {
			raw = rem
			rem = ""
		}
		// Fast-path scan: skip leading whitespace without slicing unless needed.
		start := 0
		for start < len(raw) && (raw[start] == ' ' || raw[start] == '\t' || raw[start] == '\r') {
			start++
		}
		if start == len(raw) {
			continue
		}
		if raw[start] == '{' {
			line := strings.TrimRight(raw[start:], " \t\r")
			if m, ok := parseJSONMarker(line); ok {
				metrics = append(metrics, *m)
			}
			continue
		}
		if raw[start] == 'T' && strings.HasPrefix(raw[start:], streamTriadPrefix) {
			if m, ok := parseSTREAMTriad(raw[start:]); ok {
				metrics = append(metrics, *m)
			}
			continue
		}
		if strings.Contains(raw[start:], ncclSummaryLabel) {
			if m, ok := parseNCCLSummary(raw[start:]); ok {
				metrics = append(metrics, *m)
			}
		}
	}
	if len(metrics) > maxParsedMetrics {
		// Deduplicate by metric name (preserving the latest value per distinct
		// metric in last-seen order) before applying the etcd status cap so
		// verbose repeated lines never evict earlier required benchmark metrics.
		lastIdx := make(map[string]int, len(metrics))
		for i, m := range metrics {
			lastIdx[m.Name] = i
		}
		dedup := make([]nhv1alpha1.DiagnosticMetric, 0, len(lastIdx))
		for i, m := range metrics {
			if lastIdx[m.Name] == i {
				dedup = append(dedup, m)
			}
		}
		metrics = dedup
		if len(metrics) > maxParsedMetrics {
			metrics = append([]nhv1alpha1.DiagnosticMetric(nil), metrics[len(metrics)-maxParsedMetrics:]...)
		}
	}
	return metrics
}

// CompareMetric evaluates val against threshold using operator ("lte" for <=,
// "eq" for ==, and "" or "gte" for >=).
func CompareMetric(val, threshold float64, operator string) bool {
	switch strings.ToLower(strings.TrimSpace(operator)) {
	case MetricOperatorLTE:
		return val <= threshold
	case MetricOperatorEQ:
		return math.Abs(val-threshold) <= floatEqEpsilon
	default:
		return val >= threshold
	}
}

// MetricOperatorSymbol returns a human-readable comparison symbol for operator.
func MetricOperatorSymbol(operator string) string {
	switch strings.ToLower(strings.TrimSpace(operator)) {
	case MetricOperatorLTE:
		return "<="
	case MetricOperatorEQ:
		return "=="
	default:
		return ">="
	}
}

// ParseResourceMap parses k=v resource strings (e.g. "rdma/rdma_shared_device_a=1")
// into a Kubernetes ResourceList.
func ParseResourceMap(entries []string) (corev1.ResourceList, error) {
	if len(entries) == 0 {
		return nil, nil
	}
	var out corev1.ResourceList
	for _, raw := range entries {
		s := strings.TrimSpace(raw)
		if s == "" {
			continue
		}
		k, v, ok := strings.Cut(s, "=")
		k = strings.TrimSpace(k)
		v = strings.TrimSpace(v)
		if !ok || k == "" || v == "" {
			return nil, fmt.Errorf("invalid resource entry %q: expected key=value", raw)
		}
		qty, err := resource.ParseQuantity(v)
		if err != nil {
			return nil, fmt.Errorf("invalid resource quantity for %q: %w", k, err)
		}
		if qty.Sign() < 0 {
			return nil, fmt.Errorf("invalid resource quantity for %q: must be non-negative", k)
		}
		if out == nil {
			out = make(corev1.ResourceList, len(entries))
		}
		out[corev1.ResourceName(k)] = qty
	}
	return out, nil
}

// ParseFloat parses a finite floating-point metric string.
func ParseFloat(s string) (float64, bool) {
	v, err := strconv.ParseFloat(strings.TrimSpace(s), 64)
	if err != nil || math.IsNaN(v) || math.IsInf(v, 0) {
		return 0, false
	}
	return v, true
}
