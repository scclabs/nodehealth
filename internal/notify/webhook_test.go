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

package notify

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"

	nhv1alpha1 "github.com/scclabs/nodehealth/api/v1alpha1"
)

const testWebhookURL = "https://hooks.example.com/events"

func TestNewWebhookNotifierURLValidation(t *testing.T) {
	tests := []struct {
		name      string
		url       string
		allowHTTP bool
		wantErr   bool
	}{
		{
			name:    "empty url rejected",
			url:     "",
			wantErr: true,
		},
		{
			name:    "missing host rejected",
			url:     "https://",
			wantErr: true,
		},
		{
			name:    "unsupported scheme rejected",
			url:     "ftp://hooks.example.com/events",
			wantErr: true,
		},
		{
			name:      "http rejected by default",
			url:       "http://hooks.example.com/events",
			allowHTTP: false,
			wantErr:   true,
		},
		{
			name:      "http allowed when AllowHTTP is true",
			url:       "http://hooks.example.com/events",
			allowHTTP: true,
			wantErr:   false,
		},
		{
			name:      "https allowed by default",
			url:       testWebhookURL,
			allowHTTP: false,
			wantErr:   false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			n, err := NewWebhookNotifier(WebhookConfig{
				URL:       tc.url,
				AllowHTTP: tc.allowHTTP,
			})
			if tc.wantErr {
				if err == nil {
					t.Fatalf("expected error for url %q (allowHTTP=%v), got nil", tc.url, tc.allowHTTP)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error for url %q (allowHTTP=%v): %v", tc.url, tc.allowHTTP, err)
			}
			if n == nil {
				t.Fatal("expected non-nil WebhookNotifier")
			}
		})
	}
}

func TestNewWebhookNotifierSecretFileValidation(t *testing.T) {
	t.Run("missing secret file returns error", func(t *testing.T) {
		_, err := NewWebhookNotifier(WebhookConfig{
			URL:        testWebhookURL,
			SecretFile: filepath.Join(t.TempDir(), "does-not-exist"),
		})
		if err == nil {
			t.Fatal("expected error for missing secret file")
		}
	})

	t.Run("whitespace-only secret file returns error", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "empty-secret")
		if err := os.WriteFile(path, []byte("   \n\t "), 0o600); err != nil {
			t.Fatalf("write secret file: %v", err)
		}
		_, err := NewWebhookNotifier(WebhookConfig{
			URL:        testWebhookURL,
			SecretFile: path,
		})
		if err == nil {
			t.Fatal("expected error for empty secret file")
		}
	})
}

func TestWebhookPayloadFormatAndHMACSignature(t *testing.T) {
	const rawSecret = "super-secret-signing-key"
	secretPath := filepath.Join(t.TempDir(), "webhook-secret")
	if err := os.WriteFile(secretPath, []byte("  "+rawSecret+"\n"), 0o600); err != nil {
		t.Fatalf("write secret file: %v", err)
	}

	type receivedReq struct {
		body        []byte
		contentType string
		eventHeader string
		signature   string
	}
	gotCh := make(chan receivedReq, 1)

	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		gotCh <- receivedReq{
			body:        body,
			contentType: r.Header.Get("Content-Type"),
			eventHeader: r.Header.Get(EventHeader),
			signature:   r.Header.Get(SignatureHeader),
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	fixedNow := time.Date(2026, 4, 1, 10, 0, 0, 0, time.UTC)
	sentCh := make(chan string, 1)

	notifier, err := NewWebhookNotifier(WebhookConfig{
		URL:         srv.URL,
		SecretFile:  secretPath,
		ClusterName: "prod-gpu-01",
		HTTPClient:  srv.Client(),
		Now:         func() time.Time { return fixedNow },
		OnSent: func(event, result string) {
			sentCh <- event + ":" + result
		},
	})
	if err != nil {
		t.Fatalf("NewWebhookNotifier: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- notifier.Start(ctx)
	}()
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("Start returned error: %v", err)
		}
	}()

	metric := &nhv1alpha1.DiagnosticMetric{
		Name:  "avg-bus-bandwidth",
		Value: "82.4",
		Unit:  "GB/s",
	}
	notifier.Notify(EventPayload{
		Event:   EventNodeQuarantined,
		Node:    "gpu-node-042",
		Layer:   "L3",
		Reason:  "NCCLTimeout",
		Report:  "nr-gpu-node-042-abc",
		Metric:  metric,
		Message: "Diagnostic metric avg-bus-bandwidth=82.4 GB/s below threshold 200.00; node quarantined",
	})

	var rec receivedReq
	select {
	case rec = <-gotCh:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for webhook request")
	}

	if rec.contentType != "application/json" {
		t.Fatalf("expected Content-Type application/json, got %q", rec.contentType)
	}
	if rec.eventHeader != EventNodeQuarantined {
		t.Fatalf("expected %s=%q, got %q", EventHeader, EventNodeQuarantined, rec.eventHeader)
	}

	// Independently compute expected HMAC-SHA256 signature.
	mac := hmac.New(sha256.New, []byte(rawSecret))
	_, _ = mac.Write(rec.body)
	wantSig := "sha256=" + hex.EncodeToString(mac.Sum(nil))
	if rec.signature != wantSig {
		t.Fatalf("signature mismatch: got %q, want %q", rec.signature, wantSig)
	}

	var decoded EventPayload
	if err := json.Unmarshal(rec.body, &decoded); err != nil {
		t.Fatalf("unmarshal payload: %v", err)
	}
	if decoded.Version != DefaultPayloadVersion {
		t.Errorf("version = %q, want %q", decoded.Version, DefaultPayloadVersion)
	}
	if decoded.Event != EventNodeQuarantined {
		t.Errorf("event = %q, want %q", decoded.Event, EventNodeQuarantined)
	}
	if !decoded.Timestamp.Equal(fixedNow) {
		t.Errorf("timestamp = %v, want %v", decoded.Timestamp, fixedNow)
	}
	if decoded.Cluster != "prod-gpu-01" {
		t.Errorf("cluster = %q, want %q", decoded.Cluster, "prod-gpu-01")
	}
	if decoded.Node != "gpu-node-042" {
		t.Errorf("node = %q, want %q", decoded.Node, "gpu-node-042")
	}
	if decoded.Layer != "L3" {
		t.Errorf("layer = %q, want %q", decoded.Layer, "L3")
	}
	if decoded.Reason != "NCCLTimeout" {
		t.Errorf("reason = %q, want %q", decoded.Reason, "NCCLTimeout")
	}
	if decoded.Report != "nr-gpu-node-042-abc" {
		t.Errorf("report = %q, want %q", decoded.Report, "nr-gpu-node-042-abc")
	}
	if decoded.Metric == nil || decoded.Metric.Name != "avg-bus-bandwidth" || decoded.Metric.Value != "82.4" || decoded.Metric.Unit != "GB/s" {
		t.Errorf("unexpected metric: %+v", decoded.Metric)
	}
	if decoded.Message == "" {
		t.Error("expected non-empty message")
	}

	select {
	case got := <-sentCh:
		if got != EventNodeQuarantined+":"+ResultSucceeded {
			t.Fatalf("OnSent = %q, want %q", got, EventNodeQuarantined+":"+ResultSucceeded)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for OnSent callback")
	}
}

func TestWebhookPayloadMultiMetricsDefensiveCopy(t *testing.T) {
	gotCh := make(chan EventPayload, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var p EventPayload
		if err := json.NewDecoder(r.Body).Decode(&p); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		gotCh <- p
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	notifier, err := NewWebhookNotifier(WebhookConfig{
		URL:             srv.URL,
		AllowHTTP:       true,
		AllowPrivateIPs: true,
	})
	if err != nil {
		t.Fatalf("NewWebhookNotifier: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- notifier.Start(ctx) }()
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("Start returned error: %v", err)
		}
	}()

	src := []nhv1alpha1.DiagnosticMetric{
		{Name: "dcgm_diag_pass", Value: "1", Unit: "bool"},
		{Name: "gemm_min_tflops", Value: "412.5", Unit: "TFLOPS"},
	}
	notifier.Notify(EventPayload{
		Event:   EventDiagnosticFailed,
		Node:    "gpu-node-01",
		Metric:  &src[1],
		Metrics: src,
	})
	src[0].Value = "mutated"

	select {
	case got := <-gotCh:
		if len(got.Metrics) != 2 || got.Metrics[0].Value != "1" || got.Metrics[1].Name != "gemm_min_tflops" {
			t.Fatalf("unexpected decoded multi-metrics payload: %+v", got.Metrics)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for multi-metrics webhook")
	}
}

func TestWebhookEventFiltering(t *testing.T) {
	var received []string
	var mu sync.Mutex
	gotCh := make(chan string, 4)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ev := r.Header.Get(EventHeader)
		mu.Lock()
		received = append(received, ev)
		mu.Unlock()
		gotCh <- ev
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	var droppedCount atomic.Int32
	notifier, err := NewWebhookNotifier(WebhookConfig{
		URL:             srv.URL,
		AllowHTTP:       true,
		AllowPrivateIPs: true,
		Events:          []string{EventNodeQuarantined, EventDiagnosticFailed},
		OnDropped: func(string) {
			droppedCount.Add(1)
		},
	})
	if err != nil {
		t.Fatalf("NewWebhookNotifier: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- notifier.Start(ctx)
	}()
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("Start returned unexpected error: %v", err)
		}
	}()

	notifier.Notify(EventPayload{Event: EventNodeDrained, Node: "n1"})
	notifier.Notify(EventPayload{Event: "UnrelatedEvent", Node: "n2"})
	notifier.Notify(EventPayload{Event: EventNodeQuarantined, Node: "n3"})
	notifier.Notify(EventPayload{Event: EventDiagnosticFailed, Node: "n4"})

	for i := range 2 {
		select {
		case <-gotCh:
		case <-time.After(3 * time.Second):
			t.Fatalf("timed out waiting for filtered event %d", i+1)
		}
	}

	if droppedCount.Load() != 0 {
		t.Fatalf("expected 0 dropped events for filtered events, got %d", droppedCount.Load())
	}

	mu.Lock()
	defer mu.Unlock()
	if len(received) != 2 || received[0] != EventNodeQuarantined || received[1] != EventDiagnosticFailed {
		t.Fatalf("unexpected received events: %v", received)
	}
}

func TestWebhookRetryOn5xxAndSuccess(t *testing.T) {
	var attempts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := attempts.Add(1)
		if n < 3 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	resultCh := make(chan string, 1)
	notifier, err := NewWebhookNotifier(WebhookConfig{
		URL:             srv.URL,
		AllowHTTP:       true,
		AllowPrivateIPs: true,
		MaxAttempts:     3,
		InitialBackoff:  5 * time.Millisecond,
		OnSent: func(_, result string) {
			resultCh <- result
		},
	})
	if err != nil {
		t.Fatalf("NewWebhookNotifier: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- notifier.Start(ctx)
	}()
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("Start returned unexpected error: %v", err)
		}
	}()

	notifier.Notify(EventPayload{
		Event: EventNodeQuarantined,
		Node:  "gpu-node-1",
	})

	select {
	case res := <-resultCh:
		if res != ResultSucceeded {
			t.Fatalf("expected result %q after retry, got %q", ResultSucceeded, res)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for retry completion")
	}

	if got := attempts.Load(); got != 3 {
		t.Fatalf("expected 3 attempts, got %d", got)
	}
}

func TestWebhookRedirectRejected(t *testing.T) {
	var targetHits atomic.Int32
	targetSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		targetHits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer targetSrv.Close()

	var redirectHits atomic.Int32
	redirectSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		redirectHits.Add(1)
		http.Redirect(w, r, targetSrv.URL, http.StatusFound)
	}))
	defer redirectSrv.Close()

	resultCh := make(chan string, 1)
	notifier, err := NewWebhookNotifier(WebhookConfig{
		URL:             redirectSrv.URL,
		AllowHTTP:       true,
		AllowPrivateIPs: true,
		MaxAttempts:     3,
		InitialBackoff:  5 * time.Millisecond,
		OnSent: func(_, result string) {
			resultCh <- result
		},
	})
	if err != nil {
		t.Fatalf("NewWebhookNotifier: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- notifier.Start(ctx)
	}()
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("Start returned unexpected error: %v", err)
		}
	}()

	notifier.Notify(EventPayload{
		Event: EventNodeQuarantined,
		Node:  "gpu-node-2",
	})

	select {
	case res := <-resultCh:
		if res != ResultFailed {
			t.Fatalf("expected result %q on 302 redirect, got %q", ResultFailed, res)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for redirect rejection")
	}

	if got := targetHits.Load(); got != 0 {
		t.Fatalf("redirect target must not be followed, got %d hits", got)
	}
	if got := redirectHits.Load(); got != 1 {
		t.Fatalf("expected redirect to fail without retry (1 attempt), got %d attempts", got)
	}
}

func TestWebhookQueueFullDropsNonBlocking(t *testing.T) {
	var delivered atomic.Int32
	deliveredCh := make(chan string, 4)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var p EventPayload
		if err := json.NewDecoder(r.Body).Decode(&p); err == nil {
			delivered.Add(1)
			deliveredCh <- p.Node
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	var dropped atomic.Int32
	notifier, err := NewWebhookNotifier(WebhookConfig{
		URL:             srv.URL,
		AllowHTTP:       true,
		AllowPrivateIPs: true,
		QueueSize:       2,
		OnDropped: func(string) {
			dropped.Add(1)
		},
	})
	if err != nil {
		t.Fatalf("NewWebhookNotifier: %v", err)
	}

	// Enqueue 5 events before starting the worker; Notify must never block.
	for i := range 5 {
		notifier.Notify(EventPayload{
			Event: EventNodeQuarantined,
			Node:  "node-" + string(rune('a'+i)),
		})
	}

	if got := dropped.Load(); got != 3 {
		t.Fatalf("expected 3 dropped events when queue size is 2, got %d", got)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- notifier.Start(ctx)
	}()
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("Start returned unexpected error: %v", err)
		}
	}()

	for i := range 2 {
		select {
		case <-deliveredCh:
		case <-time.After(3 * time.Second):
			t.Fatalf("timed out waiting for queued event %d", i+1)
		}
	}
	if got := delivered.Load(); got != 2 {
		t.Fatalf("expected 2 delivered events, got %d", got)
	}
}

func TestWebhookCircuitBreakerOpensAndRecovers(t *testing.T) {
	var failRequests atomic.Bool
	failRequests.Store(true)
	var serverHits atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		serverHits.Add(1)
		if failRequests.Load() {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	var clockMu sync.Mutex
	currentTime := time.Date(2026, 4, 1, 12, 0, 0, 0, time.UTC)
	nowFn := func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return currentTime
	}
	advanceClock := func(d time.Duration) {
		clockMu.Lock()
		currentTime = currentTime.Add(d)
		clockMu.Unlock()
	}

	resultCh := make(chan string, 16)
	notifier, err := NewWebhookNotifier(WebhookConfig{
		URL:                     srv.URL,
		AllowHTTP:               true,
		AllowPrivateIPs:         true,
		MaxAttempts:             1,
		InitialBackoff:          1 * time.Millisecond,
		CircuitFailureThreshold: 3,
		CircuitCooldown:         30 * time.Second,
		Now:                     nowFn,
		OnSent: func(_, result string) {
			resultCh <- result
		},
	})
	if err != nil {
		t.Fatalf("NewWebhookNotifier: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- notifier.Start(ctx)
	}()
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("Start returned unexpected error: %v", err)
		}
	}()

	waitResult := func(want string) {
		t.Helper()
		select {
		case got := <-resultCh:
			if got != want {
				t.Fatalf("OnSent result = %q, want %q", got, want)
			}
		case <-time.After(3 * time.Second):
			t.Fatalf("timed out waiting for result %q", want)
		}
	}

	// Trigger 3 consecutive failures to open the circuit breaker.
	for range 3 {
		notifier.Notify(EventPayload{Event: EventNodeQuarantined, Node: "gpu-1"})
		waitResult(ResultFailed)
	}
	if got := serverHits.Load(); got != 3 {
		t.Fatalf("expected 3 server hits before circuit open, got %d", got)
	}

	// Next event during cooldown must be short-circuited without hitting the server.
	notifier.Notify(EventPayload{Event: EventNodeQuarantined, Node: "gpu-2"})
	waitResult(ResultCircuitOpen)
	if got := serverHits.Load(); got != 3 {
		t.Fatalf("expected no server hit while circuit is open, got %d", got)
	}

	// Advance past cooldown and test half-open probe failure reopens the circuit.
	advanceClock(31 * time.Second)
	notifier.Notify(EventPayload{Event: EventNodeQuarantined, Node: "gpu-3"})
	waitResult(ResultFailed)
	if got := serverHits.Load(); got != 4 {
		t.Fatalf("expected half-open probe to hit server once, got %d", got)
	}

	// Immediately after failed probe, circuit is open again.
	notifier.Notify(EventPayload{Event: EventNodeQuarantined, Node: "gpu-4"})
	waitResult(ResultCircuitOpen)
	if got := serverHits.Load(); got != 4 {
		t.Fatalf("expected circuit to remain open after failed probe, got %d", got)
	}

	// Advance past cooldown again with healthy server -> half-open probe succeeds and closes circuit.
	failRequests.Store(false)
	advanceClock(31 * time.Second)
	notifier.Notify(EventPayload{Event: EventNodeQuarantined, Node: "gpu-5"})
	waitResult(ResultSucceeded)
	if got := serverHits.Load(); got != 5 {
		t.Fatalf("expected 5 server hits after recovery probe, got %d", got)
	}

	// Subsequent normal delivery succeeds immediately.
	notifier.Notify(EventPayload{Event: EventNodeQuarantined, Node: "gpu-6"})
	waitResult(ResultSucceeded)
	if got := serverHits.Load(); got != 6 {
		t.Fatalf("expected 6 server hits after circuit closed, got %d", got)
	}
}

func TestWebhookSSRFProtection(t *testing.T) {
	t.Run("default config blocks loopback httptest server", func(t *testing.T) {
		var serverHits atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			serverHits.Add(1)
			w.WriteHeader(http.StatusOK)
		}))
		defer srv.Close()

		resultCh := make(chan string, 1)
		notifier, err := NewWebhookNotifier(WebhookConfig{
			URL:            srv.URL,
			AllowHTTP:      true,
			MaxAttempts:    2,
			InitialBackoff: 5 * time.Millisecond,
			OnSent: func(_, result string) {
				resultCh <- result
			},
		})
		if err != nil {
			t.Fatalf("NewWebhookNotifier: %v", err)
		}

		// Verify default transport enforces TLS 1.2+.
		transport, ok := notifier.client.Transport.(*http.Transport)
		if !ok || transport.TLSClientConfig == nil {
			t.Fatal("expected custom *http.Transport with TLSClientConfig")
		}
		if transport.TLSClientConfig.MinVersion != tls.VersionTLS12 {
			t.Fatalf("expected TLS MinVersion %d, got %d", tls.VersionTLS12, transport.TLSClientConfig.MinVersion)
		}

		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() {
			done <- notifier.Start(ctx)
		}()
		defer func() {
			cancel()
			if err := <-done; err != nil {
				t.Errorf("Start returned unexpected error: %v", err)
			}
		}()

		notifier.Notify(EventPayload{
			Event: EventNodeQuarantined,
			Node:  "gpu-node-ssrf",
		})

		select {
		case res := <-resultCh:
			if res != ResultFailed {
				t.Fatalf("expected result %q when loopback is blocked, got %q", ResultFailed, res)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for SSRF rejection")
		}

		if got := serverHits.Load(); got != 0 {
			t.Fatalf("expected 0 hits on loopback server, got %d", got)
		}
	})

	t.Run("validateTargetIP matrix", func(t *testing.T) {
		tests := []struct {
			ip              string
			allowPrivateIPs bool
			wantErr         bool
		}{
			// Cloud metadata and link-local are always blocked (AWS, GCP, Alibaba Cloud, IPv6 IMDS).
			{ip: "169.254.169.254", allowPrivateIPs: false, wantErr: true},
			{ip: "169.254.169.254", allowPrivateIPs: true, wantErr: true},
			{ip: "100.100.100.200", allowPrivateIPs: false, wantErr: true},
			{ip: "100.100.100.200", allowPrivateIPs: true, wantErr: true},
			{ip: "fd00:ec2::254", allowPrivateIPs: false, wantErr: true},
			{ip: "fd00:ec2::254", allowPrivateIPs: true, wantErr: true},
			{ip: "fe80::1", allowPrivateIPs: false, wantErr: true},
			{ip: "fe80::1", allowPrivateIPs: true, wantErr: true},
			{ip: "::ffff:169.254.169.254", allowPrivateIPs: true, wantErr: true},
			{ip: "::ffff:100.100.100.200", allowPrivateIPs: true, wantErr: true},
			// NAT64, this-network, broadcast, test-net, benchmarking, and reserved are always blocked.
			{ip: "64:ff9b::169.254.169.254", allowPrivateIPs: true, wantErr: true},
			{ip: "64:ff9b:1::10.0.0.1", allowPrivateIPs: true, wantErr: true},
			{ip: "0.0.0.0", allowPrivateIPs: true, wantErr: true},
			{ip: "0.1.2.3", allowPrivateIPs: true, wantErr: true},
			{ip: "::", allowPrivateIPs: true, wantErr: true},
			{ip: "224.0.0.1", allowPrivateIPs: true, wantErr: true},
			{ip: "ff02::1", allowPrivateIPs: true, wantErr: true},
			{ip: "255.255.255.255", allowPrivateIPs: true, wantErr: true},
			{ip: "192.0.2.1", allowPrivateIPs: true, wantErr: true},
			{ip: "198.18.0.1", allowPrivateIPs: true, wantErr: true},
			{ip: "240.0.0.1", allowPrivateIPs: true, wantErr: true},
			{ip: "2001:db8::1", allowPrivateIPs: true, wantErr: true},
			// Loopback, private, and CGNAT IPs blocked by default, allowed when AllowPrivateIPs=true.
			{ip: "100.64.0.1", allowPrivateIPs: false, wantErr: true},
			{ip: "100.64.0.1", allowPrivateIPs: true, wantErr: false},
			{ip: "127.0.0.1", allowPrivateIPs: false, wantErr: true},
			{ip: "127.0.0.1", allowPrivateIPs: true, wantErr: false},
			{ip: "::1", allowPrivateIPs: false, wantErr: true},
			{ip: "::1", allowPrivateIPs: true, wantErr: false},
			{ip: "10.0.0.1", allowPrivateIPs: false, wantErr: true},
			{ip: "10.0.0.1", allowPrivateIPs: true, wantErr: false},
			{ip: "172.16.0.1", allowPrivateIPs: false, wantErr: true},
			{ip: "172.16.0.1", allowPrivateIPs: true, wantErr: false},
			{ip: "192.168.1.1", allowPrivateIPs: false, wantErr: true},
			{ip: "192.168.1.1", allowPrivateIPs: true, wantErr: false},
			{ip: "fc00::1", allowPrivateIPs: false, wantErr: true},
			{ip: "fc00::1", allowPrivateIPs: true, wantErr: false},
			// Public IPs are always allowed.
			{ip: "93.184.216.34", allowPrivateIPs: false, wantErr: false},
			{ip: "93.184.216.34", allowPrivateIPs: true, wantErr: false},
			{ip: "2606:2800:220:1:248:1893:25c8:1946", allowPrivateIPs: false, wantErr: false},
		}

		for _, tc := range tests {
			addr, err := netip.ParseAddr(tc.ip)
			if err != nil {
				t.Fatalf("parse ip %q: %v", tc.ip, err)
			}
			err = validateTargetIP(addr, tc.allowPrivateIPs)
			if tc.wantErr && err == nil {
				t.Errorf("validateTargetIP(%s, allowPrivate=%v) = nil, want error", tc.ip, tc.allowPrivateIPs)
			}
			if !tc.wantErr && err != nil {
				t.Errorf("validateTargetIP(%s, allowPrivate=%v) = %v, want nil", tc.ip, tc.allowPrivateIPs, err)
			}
		}
	})
}

func TestWebhookSecretHotReload(t *testing.T) {
	const (
		initialSecret = "initial-secret-v1"
		rotatedSecret = "rotated-secret-v2"
	)

	secretPath := filepath.Join(t.TempDir(), "webhook-secret")
	if err := os.WriteFile(secretPath, []byte(initialSecret+"\n"), 0o600); err != nil {
		t.Fatalf("write initial secret: %v", err)
	}

	type receivedReq struct {
		body      []byte
		signature string
	}
	gotCh := make(chan receivedReq, 4)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		gotCh <- receivedReq{
			body:      body,
			signature: r.Header.Get(SignatureHeader),
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	notifier, err := NewWebhookNotifier(WebhookConfig{
		URL:             srv.URL,
		AllowHTTP:       true,
		AllowPrivateIPs: true,
		SecretFile:      secretPath,
	})
	if err != nil {
		t.Fatalf("NewWebhookNotifier: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- notifier.Start(ctx)
	}()
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("Start returned unexpected error: %v", err)
		}
	}()

	// First delivery uses initial secret.
	notifier.Notify(EventPayload{Event: EventNodeQuarantined, Node: "gpu-node-1"})
	var first receivedReq
	select {
	case first = <-gotCh:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for first webhook delivery")
	}
	if want := ComputeSignature(first.body, []byte(initialSecret)); first.signature != want {
		t.Fatalf("first signature mismatch: got %q, want %q", first.signature, want)
	}

	// Rotate secret and bump mtime so hot-reload triggers reliably even on coarse filesystems.
	if err := os.WriteFile(secretPath, []byte("  "+rotatedSecret+"\n"), 0o600); err != nil {
		t.Fatalf("write rotated secret: %v", err)
	}
	futureTime := time.Now().Add(2 * time.Second)
	if err := os.Chtimes(secretPath, futureTime, futureTime); err != nil {
		t.Fatalf("chtimes rotated secret: %v", err)
	}

	// Second delivery uses rotated secret.
	notifier.Notify(EventPayload{Event: EventNodeQuarantined, Node: "gpu-node-2"})
	var second receivedReq
	select {
	case second = <-gotCh:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for second webhook delivery")
	}
	if want := ComputeSignature(second.body, []byte(rotatedSecret)); second.signature != want {
		t.Fatalf("rotated signature mismatch: got %q, want %q", second.signature, want)
	}

	// Transient invalid reload (empty file) preserves previous secret.
	if err := os.WriteFile(secretPath, []byte("   \n"), 0o600); err != nil {
		t.Fatalf("write empty secret: %v", err)
	}
	laterTime := futureTime.Add(2 * time.Second)
	if err := os.Chtimes(secretPath, laterTime, laterTime); err != nil {
		t.Fatalf("chtimes empty secret: %v", err)
	}

	notifier.Notify(EventPayload{Event: EventNodeQuarantined, Node: "gpu-node-3"})
	var third receivedReq
	select {
	case third = <-gotCh:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for third webhook delivery")
	}
	if want := ComputeSignature(third.body, []byte(rotatedSecret)); third.signature != want {
		t.Fatalf("fallback signature mismatch: got %q, want %q", third.signature, want)
	}
}

func TestSanitizeURLForLog(t *testing.T) {
	tests := []struct {
		name string
		raw  string
		want string
	}{
		{
			name: "strips query token",
			raw:  testWebhookURL + "?token=secret&foo=bar",
			want: testWebhookURL,
		},
		{
			name: "strips userinfo query and fragment",
			raw:  "https://admin:s3cr3t@hooks.example.com:8443/v1/notify?api_key=abc#section",
			want: "https://hooks.example.com:8443/v1/notify",
		},
		{
			name: "clean url unchanged",
			raw:  testWebhookURL,
			want: testWebhookURL,
		},
		{
			name: "invalid url returns placeholder",
			raw:  "://bad-url",
			want: "<invalid-url>",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := SanitizeURLForLog(tc.raw); got != tc.want {
				t.Errorf("SanitizeURLForLog(%q) = %q, want %q", tc.raw, got, tc.want)
			}
		})
	}
}

func TestWebhookAuthHeaderHotReloadAndPolicyPayload(t *testing.T) {
	dir := t.TempDir()
	authPath := filepath.Join(dir, "authorization")
	if err := os.WriteFile(authPath, []byte("Bearer token-v1\n"), 0o600); err != nil {
		t.Fatalf("write initial auth header: %v", err)
	}

	type received struct {
		auth    string
		payload EventPayload
	}
	gotCh := make(chan received, 4)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var p EventPayload
		if err := json.NewDecoder(r.Body).Decode(&p); err != nil {
			t.Errorf("decode payload: %v", err)
		}
		gotCh <- received{auth: r.Header.Get("Authorization"), payload: p}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	notifier, err := NewWebhookNotifier(WebhookConfig{
		URL:             srv.URL,
		AllowHTTP:       true,
		AllowPrivateIPs: true,
		AuthHeaderFile:  authPath,
		ClusterName:     "prod-cluster",
	})
	if err != nil {
		t.Fatalf("NewWebhookNotifier: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- notifier.Start(ctx) }()
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("Start returned unexpected error: %v", err)
		}
	}()

	const testPolicyH100 = "h100"

	// DefaultEvents must admit NodeDrainTimeout, NodeRecovered, NodeFlappingDetected and drop opt-in NodeSuspected.
	notifier.Notify(EventPayload{Event: EventNodeSuspected, Node: "ignored-node", Policy: testPolicyH100})
	notifier.Notify(EventPayload{Event: EventNodeDrainTimeout, Node: "gpu-01", Policy: testPolicyH100})

	var first received
	select {
	case first = <-gotCh:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for NodeDrainTimeout webhook")
	}
	if first.auth != "Bearer token-v1" {
		t.Fatalf("auth header = %q, want %q", first.auth, "Bearer token-v1")
	}
	if first.payload.Event != EventNodeDrainTimeout || first.payload.Policy != testPolicyH100 || first.payload.Cluster != "prod-cluster" {
		t.Fatalf("unexpected payload: %+v", first.payload)
	}

	// Rotate auth header file and verify hot-reload on NodeRecovered.
	if err := os.WriteFile(authPath, []byte("Bearer token-v2\n"), 0o600); err != nil {
		t.Fatalf("write rotated auth header: %v", err)
	}
	future := time.Now().Add(2 * time.Second)
	if err := os.Chtimes(authPath, future, future); err != nil {
		t.Fatalf("chtimes auth header: %v", err)
	}
	notifier.Notify(EventPayload{Event: EventNodeRecovered, Node: "gpu-01", Policy: testPolicyH100})

	var second received
	select {
	case second = <-gotCh:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for NodeRecovered webhook")
	}
	if second.auth != "Bearer token-v2" || second.payload.Event != EventNodeRecovered {
		t.Fatalf("unexpected rotated delivery: %+v", second)
	}
}

func TestWebhookDisablesProxyByDefault(t *testing.T) {
	noProxyNotifier, err := NewWebhookNotifier(WebhookConfig{
		URL: testWebhookURL,
	})
	if err != nil {
		t.Fatalf("NewWebhookNotifier: %v", err)
	}
	tr, ok := noProxyNotifier.client.Transport.(*http.Transport)
	if !ok {
		t.Fatalf("expected *http.Transport, got %T", noProxyNotifier.client.Transport)
	}
	if tr.Proxy != nil {
		t.Fatal("expected Proxy to be nil by default to prevent env proxy SSRF bypass")
	}

	proxyNotifier, err := NewWebhookNotifier(WebhookConfig{
		URL:        testWebhookURL,
		AllowProxy: true,
	})
	if err != nil {
		t.Fatalf("NewWebhookNotifier with AllowProxy: %v", err)
	}
	trProxy, ok := proxyNotifier.client.Transport.(*http.Transport)
	if !ok || trProxy.Proxy == nil {
		t.Fatal("expected Proxy to be configured when AllowProxy=true")
	}
}

func TestWebhookGracefulShutdownDrainsBufferedEvents(t *testing.T) {
	received := make(chan EventPayload, 4)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var p EventPayload
		if err := json.NewDecoder(r.Body).Decode(&p); err != nil {
			t.Errorf("decode payload: %v", err)
		}
		received <- p
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	notifier, err := NewWebhookNotifier(WebhookConfig{
		URL:                  srv.URL,
		AllowHTTP:            true,
		AllowPrivateIPs:      true,
		ShutdownDrainTimeout: 2 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewWebhookNotifier: %v", err)
	}

	// Enqueue events before Start is called with an already-canceled context so
	// Start immediately enters drainOnShutdown and flushes every queued event.
	notifier.Notify(EventPayload{Event: EventNodeQuarantined, Node: "node-1"})
	notifier.Notify(EventPayload{Event: EventNodeRecovered, Node: "node-2"})

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := notifier.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if len(received) != 2 {
		t.Fatalf("expected 2 drained webhook events on shutdown, got %d", len(received))
	}
}

func TestWebhookSymlinkSecretRotationSameMtimeAndSize(t *testing.T) {
	dir := t.TempDir()
	v1Dir := filepath.Join(dir, "..2026_12_16_01")
	v2Dir := filepath.Join(dir, "..2026_12_16_02")
	if err := os.MkdirAll(v1Dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(v2Dir, 0o700); err != nil {
		t.Fatal(err)
	}
	fixedTime := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	v1File := filepath.Join(v1Dir, "secret")
	v2File := filepath.Join(v2Dir, "secret")
	if err := os.WriteFile(v1File, []byte("secret-aaaa\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(v2File, []byte("secret-bbbb\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	// Force identical mtime and identical file size across both targets.
	if err := os.Chtimes(v1File, fixedTime, fixedTime); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(v2File, fixedTime, fixedTime); err != nil {
		t.Fatal(err)
	}
	dataLink := filepath.Join(dir, "..data")
	if err := os.Symlink(v1Dir, dataLink); err != nil {
		t.Fatal(err)
	}
	secretPath := filepath.Join(dir, "secret")
	if err := os.Symlink(filepath.Join("..data", "secret"), secretPath); err != nil {
		t.Fatal(err)
	}

	rs, err := newReloadingSecret(secretPath, "signing-secret")
	if err != nil {
		t.Fatalf("newReloadingSecret: %v", err)
	}
	if got := string(rs.current(logr.Discard(), testWebhookURL)); got != "secret-aaaa" {
		t.Fatalf("initial secret = %q, want secret-aaaa", got)
	}

	// Atomically swap ..data symlink like kubelet Secret volume projection.
	tmpLink := filepath.Join(dir, "..data_tmp")
	if err := os.Symlink(v2Dir, tmpLink); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(tmpLink, dataLink); err != nil {
		t.Fatal(err)
	}

	if got := string(rs.current(logr.Discard(), testWebhookURL)); got != "secret-bbbb" {
		t.Fatalf("rotated symlink secret = %q, want secret-bbbb", got)
	}
}

func TestWebhookSecretLimitsCRLFAndLiveMetricsProviders(t *testing.T) {
	dir := t.TempDir()

	// Oversized secret file (>64KiB) must be rejected.
	bigPath := filepath.Join(dir, "oversized")
	if err := os.WriteFile(bigPath, make([]byte, maxSecretFileBytes+64), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := NewWebhookNotifier(WebhookConfig{URL: testWebhookURL, SecretFile: bigPath}); err == nil {
		t.Fatal("expected error for oversized secret file")
	}

	// Auth header containing embedded CRLF must be rejected.
	crlfPath := filepath.Join(dir, "crlf-auth")
	if err := os.WriteFile(crlfPath, []byte("Bearer good\r\nX-Injected: evil\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := NewWebhookNotifier(WebhookConfig{URL: testWebhookURL, AuthHeaderFile: crlfPath}); err == nil {
		t.Fatal("expected error for auth header file containing embedded CRLF")
	}

	// Verify WebhookQueueLength and WebhookCircuitOpen reflect live state transitions.
	var failReq atomic.Bool
	failReq.Store(true)
	sentCh := make(chan string, 16)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if failReq.Load() {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	var mu sync.Mutex
	now := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	n, err := NewWebhookNotifier(WebhookConfig{
		URL:                     srv.URL,
		AllowHTTP:               true,
		AllowPrivateIPs:         true,
		MaxAttempts:             1,
		InitialBackoff:          time.Millisecond,
		CircuitFailureThreshold: 2,
		CircuitCooldown:         time.Minute,
		Now: func() time.Time {
			mu.Lock()
			defer mu.Unlock()
			return now
		},
		OnSent: func(_, result string) { sentCh <- result },
	})
	if err != nil {
		t.Fatalf("NewWebhookNotifier: %v", err)
	}

	n.Notify(EventPayload{Event: EventNodeQuarantined, Node: "n-1"})
	if got := n.WebhookQueueLength(); got != 1 {
		t.Fatalf("WebhookQueueLength = %d before Start, want 1", got)
	}
	if n.WebhookCircuitOpen() {
		t.Fatal("expected WebhookCircuitOpen=false initially")
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- n.Start(ctx) }()
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("Start error: %v", err)
		}
	}()

	n.Notify(EventPayload{Event: EventNodeQuarantined, Node: "n-2"})
	for range 2 {
		select {
		case res := <-sentCh:
			if res != ResultFailed {
				t.Fatalf("expected failed result, got %q", res)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for failed webhook results")
		}
	}
	if !n.WebhookCircuitOpen() {
		t.Fatal("expected WebhookCircuitOpen=true after hitting CircuitFailureThreshold")
	}

	// Advance past cooldown and let probe succeed -> circuit closes.
	failReq.Store(false)
	mu.Lock()
	now = now.Add(2 * time.Minute)
	mu.Unlock()
	n.Notify(EventPayload{Event: EventNodeQuarantined, Node: "n-3"})
	select {
	case res := <-sentCh:
		if res != ResultSucceeded {
			t.Fatalf("expected succeeded probe result, got %q", res)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for recovery probe")
	}
	if n.WebhookCircuitOpen() {
		t.Fatal("expected WebhookCircuitOpen=false after successful recovery probe")
	}
}

func TestV5WebhookTunnelSSRFAndStartupMetadataRejection(t *testing.T) {
	for _, blocked := range []string{
		"https://169.254.169.254/latest/meta-data",
		"https://100.100.100.200/latest/meta-data",
		"https://[fd00:ec2::254]/latest/meta-data",
		"https://[2002:a9fe:a9fe::1]/hook",
		"https://[2001:0000:4136:e378:8000:63bf:3fff:fdd2]/hook",
	} {
		if _, err := NewWebhookNotifier(WebhookConfig{
			URL:             blocked,
			AllowPrivateIPs: true,
			AllowProxy:      true,
		}); err == nil {
			t.Fatalf("expected NewWebhookNotifier to reject universally blocked literal IP %q at startup", blocked)
		}
	}

	if !slices.Contains(DefaultEvents(), EventStandbyUnavailable) {
		t.Fatalf("expected %s included in DefaultEvents()", EventStandbyUnavailable)
	}
}

func TestAuditH1_WebhookIPv6ZoneSpecialRangesAndProxyLiteralPrivateIP(t *testing.T) {
	// Zoned IPv6 addresses and special IPv6 ranges must always be blocked, even with AllowPrivateIPs=true.
	for _, blocked := range []string{
		"https://[64:ff9b::169.254.169.254%25eth0]/hook",
		"https://[fd00:ec2::254%25eth0]/latest/meta-data",
		"https://[2002:a9fe:a9fe::1%25eth0]/hook",
		"https://[::ffff:0:169.254.169.254]/hook",
		"https://[fec0::1]/hook",
		"https://[2001:2::1]/hook",
		"https://[2001:20::1]/hook",
		"https://[::169.254.169.254]/hook",
	} {
		if _, err := NewWebhookNotifier(WebhookConfig{
			URL:             blocked,
			AllowPrivateIPs: true,
			AllowProxy:      true,
		}); err == nil {
			t.Fatalf("expected NewWebhookNotifier to reject %q", blocked)
		}
	}

	// Direct validateTargetIP must reject zoned addresses even if parsed directly.
	if err := validateTargetAddress("[fd00:ec2::254%eth0]:443", true); err == nil {
		t.Fatal("expected validateTargetAddress to reject zoned IPv6 IMDSv2")
	}

	// AllowProxy=true with AllowPrivateIPs=false must reject literal private/loopback URLs at startup.
	for _, priv := range []string{"https://127.0.0.1/hook", "https://10.0.0.5/hook"} {
		if _, err := NewWebhookNotifier(WebhookConfig{
			URL:             priv,
			AllowPrivateIPs: false,
			AllowProxy:      true,
		}); err == nil {
			t.Fatalf("expected AllowProxy=true & AllowPrivateIPs=false to reject literal private IP %q", priv)
		}
	}
}

func TestNewWebhookNotifierRejectsUnknownEvents(t *testing.T) {
	if _, err := NewWebhookNotifier(WebhookConfig{
		URL:    testWebhookURL,
		Events: []string{EventNodeQuarantined, "NodeRecoverd"},
	}); err == nil {
		t.Fatal("expected NewWebhookNotifier to reject unknown event name")
	} else if !strings.Contains(err.Error(), "NodeRecoverd") {
		t.Fatalf("expected error to name the unknown event, got %v", err)
	}

	known := append(DefaultEvents(), EventNodeSuspected)
	if _, err := NewWebhookNotifier(WebhookConfig{
		URL:    testWebhookURL,
		Events: known,
	}); err != nil {
		t.Fatalf("expected all documented events to be accepted, got %v", err)
	}
	if _, err := NewWebhookNotifier(WebhookConfig{URL: testWebhookURL}); err != nil {
		t.Fatalf("expected empty event filter to default cleanly, got %v", err)
	}
}

func TestValidEventsCoversAllConstants(t *testing.T) {
	valid := ValidEvents()
	for _, want := range []string{
		EventNodeQuarantined, EventQuarantineBlockedByBudget, EventDomainFaultDetected,
		EventDiagnosticFailed, EventDiagnosticInconclusive, EventNodeDrainPending,
		EventNodeDrained, EventNodeDrainTimeout, EventNodeRecovered, EventNodeFlappingDetected,
		EventNodeSuspected, EventStandbyUnavailable, EventNodeRemediationRequested,
		EventNodeRepairRequired,
	} {
		if !slices.Contains(valid, want) {
			t.Errorf("ValidEvents() missing %q", want)
		}
	}
}

func TestWebhookGracefulShutdownDrainsInFlightRetry(t *testing.T) {
	var attempts atomic.Int32
	firstAttempt := make(chan struct{})
	var firstOnce sync.Once
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := attempts.Add(1)
		if n == 1 {
			firstOnce.Do(func() { close(firstAttempt) })
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	results := make(chan string, 4)
	notifier, err := NewWebhookNotifier(WebhookConfig{
		URL:                  srv.URL,
		AllowHTTP:            true,
		AllowPrivateIPs:      true,
		MaxAttempts:          5,
		InitialBackoff:       10 * time.Second,
		ShutdownDrainTimeout: 2 * time.Second,
		OnSent: func(_, result string) {
			results <- result
		},
	})
	if err != nil {
		t.Fatalf("NewWebhookNotifier: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- notifier.Start(ctx) }()

	notifier.Notify(EventPayload{Event: EventNodeQuarantined, Node: "node-inflight"})

	select {
	case <-firstAttempt:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for first delivery attempt")
	}
	// Cancel while the worker is sleeping in retry backoff; the payload must be
	// handed to the shutdown drain and delivered instead of being dropped.
	cancel()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Start returned error: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for Start to return")
	}

	if got := attempts.Load(); got != 2 {
		t.Fatalf("expected 2 delivery attempts (initial failure + drain retry), got %d", got)
	}
	select {
	case res := <-results:
		if res != ResultSucceeded {
			t.Fatalf("expected drain to record %q, got %q", ResultSucceeded, res)
		}
	default:
		t.Fatal("expected drain delivery to record a result")
	}
}

func TestParseRetryAfter(t *testing.T) {
	now := time.Date(2026, 12, 31, 10, 0, 0, 0, time.UTC)
	tests := []struct {
		name string
		raw  string
		want time.Duration
		ok   bool
	}{
		{name: "seconds", raw: "30", want: 30 * time.Second, ok: true},
		{name: "http date", raw: now.Add(45 * time.Second).Format(http.TimeFormat), want: 45 * time.Second, ok: true},
		{name: "zero seconds", raw: "0", want: 0, ok: false},
		{name: "negative seconds", raw: "-5", want: 0, ok: false},
		{name: "past date", raw: now.Add(-time.Minute).Format(http.TimeFormat), want: 0, ok: false},
		{name: "garbage", raw: "soon", want: 0, ok: false},
		{name: "empty", raw: "", want: 0, ok: false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := parseRetryAfter(tc.raw, now)
			if ok != tc.ok || got != tc.want {
				t.Fatalf("parseRetryAfter(%q) = (%s, %v), want (%s, %v)", tc.raw, got, ok, tc.want, tc.ok)
			}
		})
	}
}

func TestWebhookRetryAfterHeaderHonoredAndCapped(t *testing.T) {
	t.Run("honored", func(t *testing.T) {
		var attempts atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if attempts.Add(1) == 1 {
				w.Header().Set("Retry-After", "1")
				w.WriteHeader(http.StatusTooManyRequests)
				return
			}
			w.WriteHeader(http.StatusOK)
		}))
		defer srv.Close()

		notifier, err := NewWebhookNotifier(WebhookConfig{
			URL:             srv.URL,
			AllowHTTP:       true,
			AllowPrivateIPs: true,
			MaxAttempts:     2,
			InitialBackoff:  time.Millisecond,
			MaxBackoff:      5 * time.Second,
		})
		if err != nil {
			t.Fatalf("NewWebhookNotifier: %v", err)
		}
		start := time.Now()
		done := make(chan struct{})
		go func() {
			notifier.handlePayload(context.Background(), EventPayload{Event: EventNodeQuarantined, Node: "n1"}, 2)
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for retry")
		}
		if elapsed := time.Since(start); elapsed < 900*time.Millisecond {
			t.Fatalf("expected Retry-After: 1 to delay retry by ~1s, elapsed %s", elapsed)
		}
		if attempts.Load() != 2 {
			t.Fatalf("expected 2 attempts, got %d", attempts.Load())
		}
	})

	t.Run("capped by MaxBackoff", func(t *testing.T) {
		var attempts atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if attempts.Add(1) == 1 {
				w.Header().Set("Retry-After", "120")
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			w.WriteHeader(http.StatusOK)
		}))
		defer srv.Close()

		notifier, err := NewWebhookNotifier(WebhookConfig{
			URL:             srv.URL,
			AllowHTTP:       true,
			AllowPrivateIPs: true,
			MaxAttempts:     2,
			InitialBackoff:  time.Millisecond,
			MaxBackoff:      100 * time.Millisecond,
		})
		if err != nil {
			t.Fatalf("NewWebhookNotifier: %v", err)
		}
		start := time.Now()
		notifier.handlePayload(context.Background(), EventPayload{Event: EventNodeQuarantined, Node: "n1"}, 2)
		elapsed := time.Since(start)
		if elapsed > 2*time.Second {
			t.Fatalf("expected Retry-After to be capped by MaxBackoff, elapsed %s", elapsed)
		}
		if attempts.Load() != 2 {
			t.Fatalf("expected 2 attempts, got %d", attempts.Load())
		}
	})
}
