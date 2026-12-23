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

// Package straggler implements peer-group runtime slow-node (straggler) detection
// using Prometheus-compatible telemetry and standard NodeReport CRs.
package straggler

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/scclabs/nodehealth/internal/notify"
)

const (
	defaultPromTimeout      = 15 * time.Second
	maxPromResponseBytes    = 16 << 20 // 16 MiB cap to protect controller memory
	maxPromErrBodyExcerpt   = 512
	promStatusSuccess       = "success"
	promResultTypeVector    = "vector"
	promDefaultNodeLabel    = "Hostname"
	promDefaultRDMANodeLbl  = "instance"
	bytesPerSecondToGbpsDiv = 1e9 / 8.0
)

// AggMode controls how multiple samples resolving to the same Node are merged.
type AggMode uint8

const (
	// AggAvg averages multiple samples mapping to the same Node.
	AggAvg AggMode = iota
	// AggSum sums multiple samples mapping to the same Node.
	AggSum
	// AggMin selects the minimum sample value mapping to the same Node (exposes single-GPU degradation).
	AggMin
	// AggMax selects the maximum sample value mapping to the same Node.
	AggMax
)

// PromClientConfig configures the Prometheus/VictoriaMetrics HTTP query client.
type PromClientConfig struct {
	BaseURL            string
	Timeout            time.Duration
	CAFile             string
	BearerTokenFile    string
	InsecureSkipVerify bool
}

// PromClient queries a Prometheus-compatible /api/v1/query HTTP endpoint using
// only the Go standard library.
type PromClient struct {
	baseURL         string
	bearerTokenFile string
	httpClient      *http.Client
}

// NewPromClient validates cfg and returns a ready PromClient.
func NewPromClient(cfg PromClientConfig) (*PromClient, error) {
	rawURL := strings.TrimSpace(cfg.BaseURL)
	if rawURL == "" {
		return nil, fmt.Errorf("prometheus URL must not be empty")
	}
	u, err := url.Parse(rawURL)
	if err != nil {
		return nil, fmt.Errorf("invalid prometheus URL %q: %w", rawURL, err)
	}
	if (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, fmt.Errorf("prometheus URL %q must use http or https with a non-empty host", rawURL)
	}
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = defaultPromTimeout
	}

	tlsCfg := &tls.Config{
		MinVersion:         tls.VersionTLS12,
		InsecureSkipVerify: cfg.InsecureSkipVerify, //nolint:gosec // Explicitly opt-in for cluster-internal self-signed endpoints.
	}
	if caFile := strings.TrimSpace(cfg.CAFile); caFile != "" {
		pemBytes, err := os.ReadFile(caFile)
		if err != nil {
			return nil, fmt.Errorf("read prometheus CA file %q: %w", caFile, err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pemBytes) {
			return nil, fmt.Errorf("parse prometheus CA file %q: no valid certificates", caFile)
		}
		tlsCfg.RootCAs = pool
	}

	tr := &http.Transport{
		TLSClientConfig:     tlsCfg,
		MaxIdleConns:        16,
		IdleConnTimeout:     60 * time.Second,
		TLSHandshakeTimeout: 10 * time.Second,
	}
	return &PromClient{
		baseURL:         strings.TrimRight(rawURL, "/"),
		bearerTokenFile: strings.TrimSpace(cfg.BearerTokenFile),
		httpClient: &http.Client{
			Timeout:   timeout,
			Transport: tr,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
	}, nil
}

type promQueryResponse struct {
	Status    string `json:"status"`
	ErrorType string `json:"errorType,omitempty"`
	Error     string `json:"error,omitempty"`
	Data      struct {
		ResultType string       `json:"resultType"`
		Result     []promSample `json:"result"`
	} `json:"data"`
}

type promSample struct {
	Metric map[string]string `json:"metric"`
	Value  []any             `json:"value"`
}

// QueryByNode executes an instant PromQL query and maps vector samples back to
// Kubernetes Node names using labelKeys (falling back to InternalIP lookup in ipToNode).
func (c *PromClient) QueryByNode(
	ctx context.Context,
	promQL string,
	labelKeys []string,
	ipToNode map[string]string,
	agg AggMode,
) (map[string]float64, error) {
	endpoint := c.baseURL + "/api/v1/query"
	form := url.Values{"query": {promQL}}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, strings.NewReader(form.Encode()))
	if err != nil {
		return nil, fmt.Errorf("build prometheus request: %w", err)
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Accept", "application/json")
	if c.bearerTokenFile != "" {
		rawTok, err := os.ReadFile(c.bearerTokenFile)
		if err != nil {
			return nil, fmt.Errorf("read bearer token file %q: %w", c.bearerTokenFile, err)
		}
		if tok := strings.TrimSpace(string(rawTok)); tok != "" {
			req.Header.Set("Authorization", "Bearer "+tok)
		}
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		if urlErr, ok := errors.AsType[*url.Error](err); ok {
			return nil, fmt.Errorf("query prometheus %s: %w", notify.SanitizeURLForLog(urlErr.URL), urlErr.Err)
		}
		return nil, fmt.Errorf("query prometheus: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxPromResponseBytes+1))
	if err != nil {
		return nil, fmt.Errorf("read prometheus response: %w", err)
	}
	if len(body) > maxPromResponseBytes {
		return nil, fmt.Errorf("prometheus response exceeded max size %d bytes", maxPromResponseBytes)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		excerpt := strings.TrimSpace(string(body))
		if len(excerpt) > maxPromErrBodyExcerpt {
			excerpt = excerpt[:maxPromErrBodyExcerpt] + "...(truncated)"
		}
		return nil, fmt.Errorf("prometheus HTTP %d: %s", resp.StatusCode, excerpt)
	}

	var parsed promQueryResponse
	if err := json.Unmarshal(body, &parsed); err != nil {
		return nil, fmt.Errorf("decode prometheus response: %w", err)
	}
	if parsed.Status != promStatusSuccess {
		return nil, fmt.Errorf("prometheus query error (%s): %s", parsed.ErrorType, parsed.Error)
	}
	if parsed.Data.ResultType != promResultTypeVector {
		return nil, fmt.Errorf("unexpected prometheus resultType %q (expected vector)", parsed.Data.ResultType)
	}

	sums := make(map[string]float64, len(parsed.Data.Result))
	counts := make(map[string]int, len(parsed.Data.Result))
	extrema := make(map[string]float64, len(parsed.Data.Result))
	for _, sample := range parsed.Data.Result {
		val, ok := parsePromSampleValue(sample.Value)
		if !ok || math.IsNaN(val) || math.IsInf(val, 0) {
			continue
		}
		nodeName := resolveSampleNode(sample.Metric, labelKeys, ipToNode)
		if nodeName == "" {
			continue
		}
		switch agg {
		case AggMin:
			if prev, exists := extrema[nodeName]; !exists || val < prev {
				extrema[nodeName] = val
			}
		case AggMax:
			if prev, exists := extrema[nodeName]; !exists || val > prev {
				extrema[nodeName] = val
			}
		default:
			sums[nodeName] += val
			counts[nodeName]++
		}
	}
	switch agg {
	case AggMin, AggMax:
		return extrema, nil
	case AggSum:
		return sums, nil
	default:
		out := make(map[string]float64, len(sums))
		for nodeName, sum := range sums {
			out[nodeName] = sum / float64(counts[nodeName])
		}
		return out, nil
	}
}

func parsePromSampleValue(raw []any) (float64, bool) {
	if len(raw) < 2 {
		return 0, false
	}
	switch v := raw[1].(type) {
	case string:
		f, err := strconv.ParseFloat(strings.TrimSpace(v), 64)
		return f, err == nil
	case float64:
		return v, true
	default:
		return 0, false
	}
}

func resolveSampleNode(metric map[string]string, labelKeys []string, ipToNode map[string]string) string {
	for _, k := range labelKeys {
		key := strings.TrimSpace(k)
		if key == "" {
			continue
		}
		raw := strings.TrimSpace(metric[key])
		if raw == "" {
			continue
		}
		if host, _, err := net.SplitHostPort(raw); err == nil && host != "" {
			if nodeName, ok := ipToNode[host]; ok {
				return nodeName
			}
			if net.ParseIP(host) == nil {
				return host
			}
			continue
		}
		if nodeName, ok := ipToNode[raw]; ok {
			return nodeName
		}
		if net.ParseIP(raw) == nil {
			return raw
		}
	}
	return ""
}
