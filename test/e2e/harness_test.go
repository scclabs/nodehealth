//go:build e2e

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

package e2e

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"maps"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/go-logr/logr"
	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	batchv1 "k8s.io/api/batch/v1"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	eventsv1 "k8s.io/api/events/v1"
	policyv1 "k8s.io/api/policy/v1"
	schedulingv1 "k8s.io/api/scheduling/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	nhv1alpha1 "github.com/scclabs/nodehealth/api/v1alpha1"
	"github.com/scclabs/nodehealth/internal/nodehealth"
	"github.com/scclabs/nodehealth/internal/notify"
)

const (
	e2eSuiteLabelKey    = "e2e-suite"
	e2eDefaultDiagImage = "ghcr.io/scclabs/nodehealth-diag:v1"
	e2eDiagPassLogs     = "{\"metric\":{\"name\":\"ecc-uncorrected\",\"value\":0,\"unit\":\"count\"}}\n" +
		"{\"metric\":{\"name\":\"rdma-latency-us\",\"value\":2.1,\"unit\":\"us\"}}\n" +
		"# Avg bus bandwidth    : 280.5\n"
	e2eDiagFailLogs = "{\"metric\":{\"name\":\"ecc-uncorrected\",\"value\":2,\"unit\":\"count\"}}\n" +
		"{\"metric\":{\"name\":\"rdma-latency-us\",\"value\":18.4,\"unit\":\"us\"}}\n" +
		"# Avg bus bandwidth    : 95.0\n"
	e2ePassReason        = "NCCLTimeout"
	e2eHostPathDir       = "/mnt/diag-storage"
	e2eCondGPUXid        = "GPUXidError=True"
	e2eMetricBusBW       = "avg-bus-bandwidth"
	e2eZoneAZ1           = "az-1"
	e2eImgBusybox        = "busybox"
	e2eImgBusybox136     = "busybox:1.36"
	e2eLabelApp          = "app"
	e2eNSKubeSystem      = "kube-system"
	e2eProfileBasic      = "basic"
	e2ePeerModeGolden    = "GoldenPeer"
	e2eReasonPostRepair  = "PostRepairVerify"
	e2eDiagContainerName = "diagnostic"
	e2ePEMCertType       = "CERTIFICATE"
	e2eKindTrainTask     = "TrainTask"
	e2eKindNode          = "Node"
	e2eKeyAction         = "action"
	e2eCondTrue          = "True"
	e2eBoolTrue          = "true"
	e2eGPUResourceName   = "nvidia.com/gpu"
	e2eOpGTE             = "gte"
	e2eKeyResult         = "result"
	e2eKeyStatus         = "status"
	e2eKeyReason         = "reason"
	e2eKeyName           = "name"
	e2eContainerTrainer  = "trainer"
	e2eCmdReport         = "report"
)

type e2eSuiteEnv struct {
	env            *envtest.Environment
	restCfg        *rest.Config
	scheme         *runtime.Scheme
	k8s            client.Client
	proxy          *apiServerProxy
	kubeconfigPath string
	binDir         string
	managerBin     string
	stragglerBin   string
	cliBin         string
	tmpDir         string
}

var suiteEnv *e2eSuiteEnv

func TestMain(m *testing.M) {
	os.Exit(runE2ESuite(m))
}

func runE2ESuite(m *testing.M) int {
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		fmt.Fprintln(os.Stderr, "KUBEBUILDER_ASSETS is not set; run through `make test-e2e`")
		return 1
	}
	ctrl.SetLogger(logr.Discard())

	tmpDir, err := os.MkdirTemp("", "nodehealth-e2e-*")
	if err != nil {
		fmt.Fprintln(os.Stderr, "Failed to create temp dir:", err)
		return 1
	}
	defer func() { _ = os.RemoveAll(tmpDir) }()

	binDir := filepath.Join(tmpDir, "bin")
	if err := os.MkdirAll(binDir, 0o755); err != nil {
		fmt.Fprintln(os.Stderr, "Failed to create bin dir:", err)
		return 1
	}

	managerBin, stragglerBin, cliBin, err := buildE2EBinaries(binDir)
	if err != nil {
		fmt.Fprintln(os.Stderr, "Failed to build E2E binaries:", err)
		return 1
	}

	env := &envtest.Environment{
		CRDDirectoryPaths:     []string{filepath.Join("..", "..", "config", "crd", "bases")},
		ErrorIfCRDPathMissing: true,
	}
	cfg, err := env.Start()
	if err != nil {
		fmt.Fprintln(os.Stderr, "Failed to start envtest:", err)
		return 1
	}
	defer func() { _ = env.Stop() }()

	s := newE2EScheme()
	cl, err := client.New(cfg, client.Options{Scheme: s})
	if err != nil {
		fmt.Fprintln(os.Stderr, "Failed to create k8s client:", err)
		return 1
	}

	proxy, err := newAPIServerProxy(cfg)
	if err != nil {
		fmt.Fprintln(os.Stderr, "Failed to start API server proxy:", err)
		return 1
	}
	defer proxy.Close()

	kcPath := filepath.Join(tmpDir, "kubeconfig.yaml")
	if err := writeProxyKubeconfig(kcPath, proxy.URL(), proxy.CertPEM()); err != nil {
		fmt.Fprintln(os.Stderr, "Failed to write kubeconfig:", err)
		return 1
	}

	suiteEnv = &e2eSuiteEnv{
		env:            env,
		restCfg:        cfg,
		scheme:         s,
		k8s:            cl,
		proxy:          proxy,
		kubeconfigPath: kcPath,
		binDir:         binDir,
		managerBin:     managerBin,
		stragglerBin:   stragglerBin,
		cliBin:         cliBin,
		tmpDir:         tmpDir,
	}
	return m.Run()
}

func newE2EScheme() *runtime.Scheme {
	s := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(s))
	utilruntime.Must(batchv1.AddToScheme(s))
	utilruntime.Must(eventsv1.AddToScheme(s))
	utilruntime.Must(policyv1.AddToScheme(s))
	utilruntime.Must(schedulingv1.AddToScheme(s))
	utilruntime.Must(coordinationv1.AddToScheme(s))
	utilruntime.Must(admissionregistrationv1.AddToScheme(s))
	utilruntime.Must(nhv1alpha1.AddToScheme(s))
	return s
}

func buildE2EBinaries(binDir string) (managerBin, stragglerBin, cliBin string, err error) {
	repoRoot, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		return "", "", "", err
	}
	targets := []struct {
		name string
		pkg  string
		out  *string
	}{
		{"nodehealth", "./cmd", &managerBin},
		{"nodehealth-straggler", "./cmd/nodehealth-straggler", &stragglerBin},
		{"kubectl-nodehealth", "./cmd/kubectl-nodehealth", &cliBin},
	}
	for _, tgt := range targets {
		outPath := filepath.Join(binDir, tgt.name)
		*tgt.out = outPath
		cmd := exec.Command("go", "build", "-race", "-o", outPath, tgt.pkg)
		cmd.Dir = repoRoot
		if raw, buildErr := cmd.CombinedOutput(); buildErr != nil {
			return "", "", "", fmt.Errorf("build %s: %w\n%s", tgt.name, buildErr, string(raw))
		}
	}
	return managerBin, stragglerBin, cliBin, nil
}

func writeProxyKubeconfig(path, serverURL string, caPEM []byte) error {
	caB64 := base64.StdEncoding.EncodeToString(caPEM)
	content := fmt.Sprintf(`apiVersion: v1
kind: Config
clusters:
- name: e2e
  cluster:
    server: %s
    certificate-authority-data: %s
contexts:
- name: e2e
  context:
    cluster: e2e
    user: e2e-admin
current-context: e2e
users:
- name: e2e-admin
  user: {}
`, serverURL, caB64)
	return os.WriteFile(path, []byte(content), 0o600)
}

// podLogHandler serves mocked container logs for GET /api/v1/namespaces/{ns}/pods/{pod}/log.
type podLogHandler func(ns, pod, container string, w http.ResponseWriter, r *http.Request)

// apiServerProxy transparently proxies all Kubernetes REST and Watch traffic to
// envtest's real kube-apiserver while intercepting Pod /log requests (which
// envtest cannot serve without a kubelet) and supporting dynamic fault injection
// (503 outages, TCP disconnects, and 409 optimistic-lock conflict simulation).
type apiServerProxy struct {
	srv     *httptest.Server
	certPEM []byte

	mu               sync.RWMutex
	defaultLog       string
	podLogByPrefix   map[string]podLogHandler
	outageMode       string // "", "503", "disconnect"
	patchConflicts   map[string]int
	injectedConflict atomic.Int64
}

func newAPIServerProxy(cfg *rest.Config) (*apiServerProxy, error) {
	targetURL, err := url.Parse(cfg.Host)
	if err != nil {
		return nil, err
	}
	upstreamRT, err := rest.TransportFor(cfg)
	if err != nil {
		return nil, err
	}
	rp := httputil.NewSingleHostReverseProxy(targetURL)
	rp.Transport = upstreamRT
	rp.FlushInterval = -1
	rp.ErrorHandler = func(w http.ResponseWriter, _ *http.Request, _ error) {
		w.WriteHeader(http.StatusBadGateway)
	}

	p := &apiServerProxy{
		defaultLog:     e2eDiagPassLogs,
		podLogByPrefix: make(map[string]podLogHandler),
		patchConflicts: make(map[string]int),
	}

	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if p.maybeInjectOutage(w) {
			return
		}
		if p.maybeInjectPatchConflict(w, r) {
			return
		}
		if ns, pod, isLog := parsePodLogPath(r.URL.Path); isLog && r.Method == http.MethodGet {
			p.servePodLogs(ns, pod, r.URL.Query().Get("container"), w, r)
			return
		}
		r.Header.Del("Authorization")
		rp.ServeHTTP(w, r)
	})

	p.srv = httptest.NewTLSServer(handler)
	p.certPEM = pem.EncodeToMemory(&pem.Block{
		Type:  e2ePEMCertType,
		Bytes: p.srv.Certificate().Raw,
	})
	return p, nil
}

func (p *apiServerProxy) URL() string     { return p.srv.URL }
func (p *apiServerProxy) CertPEM() []byte { return p.certPEM }
func (p *apiServerProxy) Close()          { p.srv.Close() }

func (p *apiServerProxy) ResetFaults() {
	p.mu.Lock()
	p.defaultLog = e2eDiagPassLogs
	clear(p.podLogByPrefix)
	p.outageMode = ""
	clear(p.patchConflicts)
	p.mu.Unlock()
	p.injectedConflict.Store(0)
}

func (p *apiServerProxy) SetDefaultLog(content string) {
	p.mu.Lock()
	p.defaultLog = content
	p.mu.Unlock()
}

func (p *apiServerProxy) SetPodLogHandler(nsPrefix string, fn podLogHandler) {
	p.mu.Lock()
	if fn == nil {
		delete(p.podLogByPrefix, nsPrefix)
	} else {
		p.podLogByPrefix[nsPrefix] = fn
	}
	p.mu.Unlock()
}

func (p *apiServerProxy) SetOutageMode(mode string) {
	p.mu.Lock()
	p.outageMode = mode
	p.mu.Unlock()
}

// InjectPatchConflicts injects count HTTP 409 Conflict responses for PATCH requests
// whose URL path contains pathSubstring.
func (p *apiServerProxy) InjectPatchConflicts(pathSubstring string, count int) {
	p.mu.Lock()
	if count <= 0 {
		delete(p.patchConflicts, pathSubstring)
	} else {
		p.patchConflicts[pathSubstring] = count
	}
	p.mu.Unlock()
}

func (p *apiServerProxy) InjectedConflicts() int64 {
	return p.injectedConflict.Load()
}

func (p *apiServerProxy) maybeInjectOutage(w http.ResponseWriter) bool {
	p.mu.RLock()
	mode := p.outageMode
	p.mu.RUnlock()
	if mode == "" {
		return false
	}
	if mode == "disconnect" {
		if hj, ok := w.(http.Hijacker); ok {
			if conn, _, err := hj.Hijack(); err == nil {
				_ = conn.Close()
				return true
			}
		}
	}
	writeK8sStatusError(w, http.StatusServiceUnavailable, metav1.StatusReasonServiceUnavailable, "injected api outage")
	return true
}

func (p *apiServerProxy) maybeInjectPatchConflict(w http.ResponseWriter, r *http.Request) bool {
	if r.Method != http.MethodPatch {
		return false
	}
	p.mu.Lock()
	matched := false
	for sub, rem := range p.patchConflicts {
		if rem > 0 && strings.Contains(r.URL.Path, sub) {
			p.patchConflicts[sub] = rem - 1
			matched = true
			break
		}
	}
	p.mu.Unlock()
	if !matched {
		return false
	}
	p.injectedConflict.Add(1)
	writeK8sStatusError(w, http.StatusConflict, metav1.StatusReasonConflict, "injected optimistic lock conflict")
	return true
}

func (p *apiServerProxy) servePodLogs(ns, pod, container string, w http.ResponseWriter, r *http.Request) {
	p.mu.RLock()
	var fn podLogHandler
	fullKey := ns + "/" + pod
	bestLen := -1
	for prefix, cand := range p.podLogByPrefix {
		if strings.HasPrefix(fullKey, prefix) && len(prefix) > bestLen {
			fn = cand
			bestLen = len(prefix)
		}
	}
	defLog := p.defaultLog
	p.mu.RUnlock()

	if fn != nil {
		fn(ns, pod, container, w, r)
		return
	}
	w.Header().Set("Content-Type", "text/plain")
	w.WriteHeader(http.StatusOK)
	_, _ = io.WriteString(w, defLog)
}

func parsePodLogPath(path string) (ns, pod string, ok bool) {
	const prefix = "/api/v1/namespaces/"
	if !strings.HasPrefix(path, prefix) || !strings.HasSuffix(path, "/log") {
		return "", "", false
	}
	trimmed := strings.TrimSuffix(strings.TrimPrefix(path, prefix), "/log")
	parts := strings.Split(trimmed, "/")
	if len(parts) != 3 || parts[1] != "pods" || parts[0] == "" || parts[2] == "" {
		return "", "", false
	}
	return parts[0], parts[2], true
}

func writeK8sStatusError(w http.ResponseWriter, code int32, reason metav1.StatusReason, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(int(code))
	st := metav1.Status{
		APIVersion: "v1", Kind: "Status",
		Status:  metav1.StatusFailure,
		Message: msg,
		Reason:  reason,
		Code:    code,
	}
	_ = json.NewEncoder(w).Encode(st)
}

// syncBuffer is a goroutine-safe bytes.Buffer for capturing subprocess logs.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

type procHandle struct {
	t           *testing.T
	name        string
	cmd         *exec.Cmd
	logs        *syncBuffer
	probeAddr   string
	metricsAddr string
	done        chan error
	stopped     atomic.Bool
}

var (
	reservedPortsMu sync.Mutex
	issuedPorts     = map[int]struct{}{}
)

// reservePort returns a free localhost TCP port that has not been handed out
// before in this test process. The kernel may reassign the same ephemeral port
// to back-to-back listeners, so closing the probe listener alone is not enough
// to guarantee uniqueness between e.g. the health-probe and metrics ports.
func reservePort(t *testing.T) int {
	t.Helper()
	reservedPortsMu.Lock()
	defer reservedPortsMu.Unlock()
	for attempt := 0; attempt < 64; attempt++ {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("reserve free TCP port: %v", err)
		}
		port := ln.Addr().(*net.TCPAddr).Port
		_ = ln.Close()
		if _, used := issuedPorts[port]; used {
			continue
		}
		issuedPorts[port] = struct{}{}
		return port
	}
	t.Fatalf("reserve free TCP port: failed to find an unused port after 64 attempts")
	return 0
}

func TestReservePortReturnsUniquePorts(t *testing.T) {
	seen := map[int]bool{}
	for i := 0; i < 64; i++ {
		p := reservePort(t)
		if seen[p] {
			t.Fatalf("reservePort returned duplicate port %d", p)
		}
		seen[p] = true
	}
}

func startProcess(t *testing.T, name, binPath string, args []string, probePort, metricsPort int) *procHandle {
	t.Helper()
	cmd := exec.Command(binPath, args...)
	cmd.Env = append(os.Environ(),
		"KUBECONFIG="+suiteEnv.kubeconfigPath,
		"GORACE=halt_on_error=1",
	)
	logs := &syncBuffer{}
	cmd.Stdout = logs
	cmd.Stderr = logs

	if err := cmd.Start(); err != nil {
		t.Fatalf("start %s: %v", name, err)
	}
	h := &procHandle{
		t:           t,
		name:        name,
		cmd:         cmd,
		logs:        logs,
		probeAddr:   fmt.Sprintf("127.0.0.1:%d", probePort),
		metricsAddr: fmt.Sprintf("127.0.0.1:%d", metricsPort),
		done:        make(chan error, 1),
	}
	go func() {
		h.done <- cmd.Wait()
	}()
	t.Cleanup(func() {
		if !h.stopped.Load() {
			_ = h.stopWithSignal(syscall.SIGTERM, 10*time.Second)
		}
		if t.Failed() {
			t.Logf("=== %s logs ===\n%s", h.name, h.logs.String())
		}
	})
	return h
}

func (h *procHandle) waitReady(timeout time.Duration) {
	h.t.Helper()
	httpClient := &http.Client{Timeout: time.Second}
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		select {
		case err := <-h.done:
			h.stopped.Store(true)
			h.t.Fatalf("%s exited prematurely (%v)\nlogs:\n%s", h.name, err, h.logs.String())
		default:
		}
		hzOK := probeEndpointOK(httpClient, "http://"+h.probeAddr+"/healthz")
		rzOK := probeEndpointOK(httpClient, "http://"+h.probeAddr+"/readyz")
		if hzOK && rzOK {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	h.t.Fatalf("timed out waiting for %s /healthz & /readyz on %s\nlogs:\n%s",
		h.name, h.probeAddr, h.logs.String())
}

func probeEndpointOK(c *http.Client, rawURL string) bool {
	resp, err := c.Get(rawURL)
	if err != nil {
		return false
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	return resp.StatusCode == http.StatusOK
}

func (h *procHandle) stopWithSignal(sig syscall.Signal, timeout time.Duration) error {
	if !h.stopped.CompareAndSwap(false, true) {
		return nil
	}
	if h.cmd.Process != nil {
		_ = h.cmd.Process.Signal(sig)
	}
	select {
	case err := <-h.done:
		return err
	case <-time.After(timeout):
		if h.cmd.Process != nil {
			_ = h.cmd.Process.Kill()
		}
		killErr := <-h.done
		return fmt.Errorf("%s did not exit within %s after %s (kill err: %v)", h.name, timeout, sig, killErr)
	}
}

func (h *procHandle) gracefulStop() {
	h.t.Helper()
	if err := h.stopWithSignal(syscall.SIGTERM, 15*time.Second); err != nil {
		h.t.Fatalf("%s failed graceful shutdown: %v\nlogs:\n%s", h.name, err, h.logs.String())
	}
}

func (h *procHandle) crashKill() {
	h.t.Helper()
	_ = h.stopWithSignal(syscall.SIGKILL, 5*time.Second)
}

func (h *procHandle) scrapeMetrics() map[string]*dto.MetricFamily {
	h.t.Helper()
	resp, err := (&http.Client{Timeout: 5 * time.Second}).Get("http://" + h.metricsAddr + "/metrics")
	if err != nil {
		h.t.Fatalf("scrape %s metrics: %v", h.name, err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		h.t.Fatalf("scrape %s metrics status %d", h.name, resp.StatusCode)
	}
	parser := expfmt.NewTextParser(model.UTF8Validation)
	fams, err := parser.TextToMetricFamilies(resp.Body)
	if err != nil {
		h.t.Fatalf("parse %s metrics: %v", h.name, err)
	}
	return fams
}

func metricValue(fams map[string]*dto.MetricFamily, name string, matchLabels map[string]string) (float64, bool) {
	mf, ok := fams[name]
	if !ok {
		return 0, false
	}
	for _, m := range mf.GetMetric() {
		if !labelsMatch(m.GetLabel(), matchLabels) {
			continue
		}
		switch mf.GetType() {
		case dto.MetricType_COUNTER:
			return m.GetCounter().GetValue(), true
		case dto.MetricType_GAUGE:
			return m.GetGauge().GetValue(), true
		case dto.MetricType_HISTOGRAM:
			return float64(m.GetHistogram().GetSampleCount()), true
		}
	}
	return 0, false
}

func labelsMatch(pairs []*dto.LabelPair, want map[string]string) bool {
	for k, v := range want {
		found := false
		for _, lp := range pairs {
			if lp.GetName() == k && lp.GetValue() == v {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	return true
}

// runCLI invokes the compiled kubectl-nodehealth binary with the E2E kubeconfig.
func runCLI(t *testing.T, args ...string) (stdout, stderr string, exitCode int) {
	t.Helper()
	fullArgs := append([]string{"--kubeconfig", suiteEnv.kubeconfigPath}, args...)
	cmd := exec.Command(suiteEnv.cliBin, fullArgs...)
	cmd.Env = append(os.Environ(), "GORACE=halt_on_error=1")
	var outBuf, errBuf bytes.Buffer
	cmd.Stdout = &outBuf
	cmd.Stderr = &errBuf
	err := cmd.Run()
	if err != nil {
		if exitErr, ok := errors.AsType[*exec.ExitError](err); ok {
			return outBuf.String(), errBuf.String(), exitErr.ExitCode()
		}
		t.Fatalf("exec kubectl-nodehealth %v: %v", args, err)
	}
	return outBuf.String(), errBuf.String(), 0
}

// runBinaryExpectFail invokes binPath with args and verifies non-zero exit without panic.
func runBinaryExpectFail(t *testing.T, binPath string, args ...string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, binPath, args...)
	cmd.Env = append(os.Environ(),
		"KUBECONFIG="+suiteEnv.kubeconfigPath,
		"GORACE=halt_on_error=1",
	)
	out, err := cmd.CombinedOutput()
	if err == nil {
		t.Fatalf("expected %s %v to fail, but succeeded:\n%s", filepath.Base(binPath), args, string(out))
	}
	if strings.Contains(string(out), "panic:") || strings.Contains(string(out), "DATA RACE") {
		t.Fatalf("%s %v crashed with panic/race:\n%s", filepath.Base(binPath), args, string(out))
	}
}

type recordedWebhook struct {
	Payload    notify.EventPayload
	EventHdr   string
	SigHdr     string
	AuthHdr    string
	ReceivedAt time.Time
}

type webhookSinkMode int

const (
	webhookModeOK webhookSinkMode = iota
	webhookModeStatus
	webhookModeHang
	webhookModeDisconnect
)

type webhookSink struct {
	srv        *httptest.Server
	secretFile string
	authFile   string

	mu            sync.Mutex
	secret        string
	authHeader    string
	mode          webhookSinkMode
	statusCode    int
	hangDelay     time.Duration
	events        []recordedWebhook
	totalRequests int
	authFailures  int
}

func newWebhookSink(t *testing.T, initialSecret, initialAuth string) *webhookSink {
	t.Helper()
	dir := t.TempDir()
	ws := &webhookSink{
		secret:     initialSecret,
		authHeader: initialAuth,
		mode:       webhookModeOK,
		statusCode: http.StatusOK,
	}
	if initialSecret != "" {
		ws.secretFile = filepath.Join(dir, "hmac-secret")
		if err := os.WriteFile(ws.secretFile, []byte(initialSecret+"\n"), 0o600); err != nil {
			t.Fatalf("write webhook secret file: %v", err)
		}
	}
	if initialAuth != "" {
		ws.authFile = filepath.Join(dir, "auth-header")
		if err := os.WriteFile(ws.authFile, []byte(initialAuth+"\n"), 0o600); err != nil {
			t.Fatalf("write webhook auth file: %v", err)
		}
	}
	ws.srv = httptest.NewServer(http.HandlerFunc(ws.handle))
	t.Cleanup(ws.srv.Close)
	return ws
}

func (ws *webhookSink) URL() string { return ws.srv.URL }

func (ws *webhookSink) SetModeOK() {
	ws.mu.Lock()
	ws.mode = webhookModeOK
	ws.statusCode = http.StatusOK
	ws.mu.Unlock()
}

func (ws *webhookSink) SetModeStatus(code int) {
	ws.mu.Lock()
	ws.mode = webhookModeStatus
	ws.statusCode = code
	ws.mu.Unlock()
}

func (ws *webhookSink) SetModeHang(delay time.Duration) {
	ws.mu.Lock()
	ws.mode = webhookModeHang
	ws.hangDelay = delay
	ws.mu.Unlock()
}

func (ws *webhookSink) SetModeDisconnect() {
	ws.mu.Lock()
	ws.mode = webhookModeDisconnect
	ws.mu.Unlock()
}

// RotateCredentials atomically updates both secret and auth files on disk and
// bumps their modTime so reloadingSecret reloads immediately.
func (ws *webhookSink) RotateCredentials(t *testing.T, newSecret, newAuth string) {
	t.Helper()
	future := time.Now().Add(2 * time.Second)
	ws.mu.Lock()
	ws.secret = newSecret
	ws.authHeader = newAuth
	ws.mu.Unlock()

	if ws.secretFile != "" {
		if err := os.WriteFile(ws.secretFile, []byte(newSecret+"\n"), 0o600); err != nil {
			t.Fatalf("rotate secret file: %v", err)
		}
		_ = os.Chtimes(ws.secretFile, future, future)
	}
	if ws.authFile != "" {
		if err := os.WriteFile(ws.authFile, []byte(newAuth+"\n"), 0o600); err != nil {
			t.Fatalf("rotate auth file: %v", err)
		}
		_ = os.Chtimes(ws.authFile, future, future)
	}
}

func (ws *webhookSink) handle(w http.ResponseWriter, r *http.Request) {
	ws.mu.Lock()
	ws.totalRequests++
	mode := ws.mode
	code := ws.statusCode
	hang := ws.hangDelay
	secret := ws.secret
	auth := ws.authHeader
	ws.mu.Unlock()

	switch mode {
	case webhookModeDisconnect:
		if hj, ok := w.(http.Hijacker); ok {
			if conn, _, err := hj.Hijack(); err == nil {
				_ = conn.Close()
				return
			}
		}
		w.WriteHeader(http.StatusInternalServerError)
		return
	case webhookModeHang:
		select {
		case <-r.Context().Done():
			return
		case <-time.After(hang):
		}
		w.WriteHeader(http.StatusGatewayTimeout)
		return
	case webhookModeStatus:
		w.WriteHeader(code)
		return
	}

	body, err := io.ReadAll(r.Body)
	if err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	if secret != "" {
		mac := hmac.New(sha256.New, []byte(secret))
		_, _ = mac.Write(body)
		wantSig := notify.SignaturePrefix + hex.EncodeToString(mac.Sum(nil))
		if r.Header.Get(notify.SignatureHeader) != wantSig {
			ws.mu.Lock()
			ws.authFailures++
			ws.mu.Unlock()
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
	}
	if auth != "" && r.Header.Get("Authorization") != auth {
		ws.mu.Lock()
		ws.authFailures++
		ws.mu.Unlock()
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	var payload notify.EventPayload
	if err := json.Unmarshal(body, &payload); err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	ws.mu.Lock()
	ws.events = append(ws.events, recordedWebhook{
		Payload:    payload,
		EventHdr:   r.Header.Get(notify.EventHeader),
		SigHdr:     r.Header.Get(notify.SignatureHeader),
		AuthHdr:    r.Header.Get("Authorization"),
		ReceivedAt: time.Now(),
	})
	ws.mu.Unlock()
	w.WriteHeader(http.StatusOK)
}

func (ws *webhookSink) Events() []recordedWebhook {
	ws.mu.Lock()
	defer ws.mu.Unlock()
	out := make([]recordedWebhook, len(ws.events))
	copy(out, ws.events)
	return out
}

func (ws *webhookSink) HasEvent(evName, node string) bool {
	for _, rec := range ws.Events() {
		if rec.Payload.Event == evName && (node == "" || rec.Payload.Node == node) {
			return true
		}
	}
	return false
}

func (ws *webhookSink) RequestCount() int {
	ws.mu.Lock()
	defer ws.mu.Unlock()
	return ws.totalRequests
}

// promMock serves a mock Prometheus /api/v1/query HTTP endpoint with fault injection.
type promMock struct {
	srv *httptest.Server

	mu         sync.RWMutex
	mode       string // "", "503", "hang", "disconnect", "badjson"
	hangDelay  time.Duration
	smClocks   map[string]float64
	gpuUtils   map[string]float64
	intraSkew  map[string]float64
	tensorAct  map[string]float64
	rdmaBW     map[string]float64
	rdmaErr    map[string]float64
	queryCount atomic.Int64
}

func newPromMock(t *testing.T) *promMock {
	t.Helper()
	pm := &promMock{
		smClocks:  make(map[string]float64),
		gpuUtils:  make(map[string]float64),
		intraSkew: make(map[string]float64),
		tensorAct: make(map[string]float64),
		rdmaBW:    make(map[string]float64),
		rdmaErr:   make(map[string]float64),
	}
	pm.srv = httptest.NewServer(http.HandlerFunc(pm.handle))
	t.Cleanup(pm.srv.Close)
	return pm
}

func (pm *promMock) URL() string { return pm.srv.URL }

func (pm *promMock) SetMode(mode string, hangDelay time.Duration) {
	pm.mu.Lock()
	pm.mode = mode
	pm.hangDelay = hangDelay
	pm.mu.Unlock()
}

func (pm *promMock) SetNodeMetrics(node string, smClock, gpuUtil float64) {
	pm.mu.Lock()
	pm.smClocks[node] = smClock
	pm.gpuUtils[node] = gpuUtil
	pm.mu.Unlock()
}

func (pm *promMock) handle(w http.ResponseWriter, r *http.Request) {
	pm.queryCount.Add(1)
	pm.mu.RLock()
	mode := pm.mode
	hang := pm.hangDelay
	pm.mu.RUnlock()

	switch mode {
	case "disconnect":
		if hj, ok := w.(http.Hijacker); ok {
			if conn, _, err := hj.Hijack(); err == nil {
				_ = conn.Close()
				return
			}
		}
		w.WriteHeader(http.StatusInternalServerError)
		return
	case "hang":
		select {
		case <-r.Context().Done():
			return
		case <-time.After(hang):
		}
		w.WriteHeader(http.StatusGatewayTimeout)
		return
	case "503":
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = io.WriteString(w, "upstream unavailable")
		return
	case "badjson":
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "{not-valid-json")
		return
	}

	_ = r.ParseForm()
	q := r.FormValue("query")

	pm.mu.RLock()
	var data map[string]float64
	labelKey := "Hostname"
	switch {
	case strings.Contains(q, "clamp_min"):
		data = pm.intraSkew
	case strings.Contains(q, "DCGM_FI_DEV_SM_CLOCK"):
		data = pm.smClocks
	case strings.Contains(q, "DCGM_FI_DEV_GPU_UTIL"):
		data = pm.gpuUtils
	case strings.Contains(q, "DCGM_FI_PROF_PIPE_TENSOR_ACTIVE"):
		data = pm.tensorAct
	case strings.Contains(q, "node_infiniband_port_data"):
		data = pm.rdmaBW
		labelKey = "instance"
	case strings.Contains(q, "node_infiniband_"):
		data = pm.rdmaErr
		labelKey = "instance"
	}
	results := make([]map[string]any, 0, len(data))
	nowUnix := float64(time.Now().Unix())
	for n, v := range data {
		results = append(results, map[string]any{
			"metric": map[string]string{labelKey: n},
			"value":  []any{nowUnix, fmt.Sprintf("%.4f", v)},
		})
	}
	pm.mu.RUnlock()

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		e2eKeyStatus: "success",
		"data": map[string]any{
			"resultType": "vector",
			e2eKeyResult: results,
		},
	})
}

// generateWebhookCerts creates a self-signed CA + server TLS keypair for 127.0.0.1
// and writes tls.crt and tls.key into certDir.
func generateWebhookCerts(t *testing.T, certDir string) []byte {
	t.Helper()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate CA key: %v", err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "nodehealth-e2e-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatalf("create CA cert: %v", err)
	}
	caPEM := pem.EncodeToMemory(&pem.Block{Type: e2ePEMCertType, Bytes: caDER})

	srvKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate server key: %v", err)
	}
	srvTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: "127.0.0.1"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		DNSNames:     []string{"localhost"},
	}
	srvDER, err := x509.CreateCertificate(rand.Reader, srvTmpl, caTmpl, &srvKey.PublicKey, caKey)
	if err != nil {
		t.Fatalf("create server cert: %v", err)
	}
	srvCertPEM := pem.EncodeToMemory(&pem.Block{Type: e2ePEMCertType, Bytes: srvDER})
	srvKeyDER, err := x509.MarshalECPrivateKey(srvKey)
	if err != nil {
		t.Fatalf("marshal server key: %v", err)
	}
	srvKeyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: srvKeyDER})

	if err := os.WriteFile(filepath.Join(certDir, "tls.crt"), srvCertPEM, 0o600); err != nil {
		t.Fatalf("write tls.crt: %v", err)
	}
	if err := os.WriteFile(filepath.Join(certDir, "tls.key"), srvKeyPEM, 0o600); err != nil {
		t.Fatalf("write tls.key: %v", err)
	}
	return caPEM
}

func testCtx(t *testing.T) context.Context {
	t.Helper()
	c, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	t.Cleanup(cancel)
	return c
}

func waitUntil(t *testing.T, timeout time.Duration, desc string, fn func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if fn() {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("timed out after %s waiting for %s", timeout, desc)
}

func ensureNamespace(t *testing.T, name string) {
	t.Helper()
	ns := &corev1.Namespace{Name: name}
	if err := suiteEnv.k8s.Create(context.Background(), ns); err != nil && !apierrors.IsAlreadyExists(err) {
		t.Fatalf("create namespace %s: %v", name, err)
	}
}

func ensurePriorityClass(t *testing.T, name string, value int32) {
	t.Helper()
	pc := &schedulingv1.PriorityClass{
		Name:  name,
		Value: value,
	}
	if err := suiteEnv.k8s.Create(context.Background(), pc); err != nil && !apierrors.IsAlreadyExists(err) {
		t.Fatalf("create PriorityClass %s: %v", name, err)
	}
	t.Cleanup(func() {
		_ = suiteEnv.k8s.Delete(context.Background(), &schedulingv1.PriorityClass{
			Name: name,
		})
	})
}

func createBlockingPDB(t *testing.T, ns, name, appVal string) *policyv1.PodDisruptionBudget {
	t.Helper()
	c := context.Background()
	pdb := &policyv1.PodDisruptionBudget{
		Name: name, Namespace: ns,
		Spec: policyv1.PodDisruptionBudgetSpec{
			MinAvailable: new(intstr.FromInt32(1)),
			Selector:     &metav1.LabelSelector{MatchLabels: map[string]string{e2eLabelApp: appVal}},
		},
	}
	if err := suiteEnv.k8s.Create(c, pdb); err != nil {
		t.Fatalf("create PDB %s/%s: %v", ns, name, err)
	}
	pdb.Status = policyv1.PodDisruptionBudgetStatus{
		ObservedGeneration: pdb.Generation,
		CurrentHealthy:     1,
		DesiredHealthy:     1,
		ExpectedPods:       1,
		DisruptionsAllowed: 0,
	}
	if err := suiteEnv.k8s.Status().Update(c, pdb); err != nil {
		t.Fatalf("update PDB status %s/%s: %v", ns, name, err)
	}
	t.Cleanup(func() { _ = suiteEnv.k8s.Delete(context.Background(), pdb) })
	return pdb
}

type nodeOpts struct {
	suite       string
	zone        string
	gpuProduct  string
	gpuCount    string
	extraLabels map[string]string
	annotations map[string]string
	taints      []corev1.Taint
	internalIP  string
}

func createReadyNode(t *testing.T, name string, opts nodeOpts) {
	t.Helper()
	lbls := map[string]string{
		e2eSuiteLabelKey:              opts.suite,
		nodehealth.HostnameLabel:      name,
		"nvidia.com/gpu.product":      defaultString(opts.gpuProduct, "H100-SXM5-80GB"),
		"topology.kubernetes.io/zone": defaultString(opts.zone, e2eZoneAZ1),
	}
	maps.Copy(lbls, opts.extraLabels)
	n := &corev1.Node{
		Name:        name,
		Labels:      lbls,
		Annotations: opts.annotations,
		Spec:        corev1.NodeSpec{Taints: opts.taints},
	}
	if err := suiteEnv.k8s.Create(context.Background(), n); err != nil {
		t.Fatalf("create node %s: %v", name, err)
	}
	n.Status.Conditions = []corev1.NodeCondition{{
		Type:               corev1.NodeReady,
		Status:             corev1.ConditionTrue,
		LastTransitionTime: metav1.Now(),
	}}
	if opts.gpuCount != "" {
		qty := resource.MustParse(opts.gpuCount)
		n.Status.Allocatable = corev1.ResourceList{
			corev1.ResourceName(e2eGPUResourceName): qty,
		}
		n.Status.Capacity = corev1.ResourceList{
			corev1.ResourceName(e2eGPUResourceName): qty.DeepCopy(),
		}
	}
	if opts.internalIP != "" {
		n.Status.Addresses = []corev1.NodeAddress{{
			Type:    corev1.NodeInternalIP,
			Address: opts.internalIP,
		}}
	}
	if err := suiteEnv.k8s.Status().Update(context.Background(), n); err != nil {
		t.Fatalf("update ready status for node %s: %v", name, err)
	}
	t.Cleanup(func() {
		forceDeleteNode(name)
	})
}

func forceDeleteNode(name string) {
	var cur corev1.Node
	if err := suiteEnv.k8s.Get(context.Background(), types.NamespacedName{Name: name}, &cur); err == nil {
		if len(cur.Finalizers) > 0 {
			cur.Finalizers = nil
			_ = suiteEnv.k8s.Update(context.Background(), &cur)
		}
		_ = suiteEnv.k8s.Delete(context.Background(), &cur)
	}
}

func forceDeleteReportsForNode(nodeName string) {
	var list nhv1alpha1.NodeReportList
	if err := suiteEnv.k8s.List(context.Background(), &list); err != nil {
		return
	}
	for i := range list.Items {
		r := &list.Items[i]
		if r.Spec.NodeName != nodeName {
			continue
		}
		if len(r.Finalizers) > 0 {
			r.Finalizers = nil
			_ = suiteEnv.k8s.Update(context.Background(), r)
		}
		_ = suiteEnv.k8s.Delete(context.Background(), r)
	}
}

func deleteJobsInNamespace(ns string) {
	var list batchv1.JobList
	if err := suiteEnv.k8s.List(context.Background(), &list, client.InNamespace(ns)); err != nil {
		return
	}
	prop := metav1.DeletePropagationBackground
	for i := range list.Items {
		_ = suiteEnv.k8s.Delete(context.Background(), &list.Items[i], &client.DeleteOptions{PropagationPolicy: &prop})
	}
}

func deletePodsInNamespace(ns string) {
	var list corev1.PodList
	if err := suiteEnv.k8s.List(context.Background(), &list, client.InNamespace(ns)); err != nil {
		return
	}
	for i := range list.Items {
		_ = suiteEnv.k8s.Delete(context.Background(), &list.Items[i], client.GracePeriodSeconds(0))
	}
}

func deleteEventsInNamespace(ns string) {
	var list eventsv1.EventList
	if err := suiteEnv.k8s.List(context.Background(), &list, client.InNamespace(ns)); err != nil {
		return
	}
	for i := range list.Items {
		_ = suiteEnv.k8s.Delete(context.Background(), &list.Items[i])
	}
}

func setNodeCondition(
	t *testing.T,
	nodeName string,
	condType corev1.NodeConditionType,
	status corev1.ConditionStatus,
	transitionAt time.Time,
	message string,
) {
	t.Helper()
	var n corev1.Node
	if err := suiteEnv.k8s.Get(context.Background(), types.NamespacedName{Name: nodeName}, &n); err != nil {
		t.Fatalf("get node %s: %v", nodeName, err)
	}
	updated := false
	for i := range n.Status.Conditions {
		if n.Status.Conditions[i].Type == condType {
			n.Status.Conditions[i].Status = status
			n.Status.Conditions[i].LastTransitionTime = metav1.NewTime(transitionAt)
			n.Status.Conditions[i].Message = message
			updated = true
			break
		}
	}
	if !updated {
		n.Status.Conditions = append(n.Status.Conditions, corev1.NodeCondition{
			Type:               condType,
			Status:             status,
			LastTransitionTime: metav1.NewTime(transitionAt),
			Message:            message,
		})
	}
	if err := suiteEnv.k8s.Status().Update(context.Background(), &n); err != nil {
		t.Fatalf("update condition %s=%s on node %s: %v", condType, status, nodeName, err)
	}
}

func createDiagPodForJob(t *testing.T, job *batchv1.Job, nodeName string) *corev1.Pod {
	t.Helper()
	podLabels := map[string]string{
		nodehealth.ManagedByLabel: nodehealth.ManagedByValue,
		nodehealth.NodeLabel:      nodehealth.SafeLabelValue(nodeName),
		"job-name":                job.Name,
	}
	maps.Copy(podLabels, job.Spec.Template.Labels)
	podAnn := map[string]string{nodehealth.NodeNameAnnotation: nodeName}
	maps.Copy(podAnn, job.Spec.Template.Annotations)
	pod := &corev1.Pod{
		Name:        job.Name + "-pod",
		Namespace:   job.Namespace,
		Labels:      podLabels,
		Annotations: podAnn,
		Spec: corev1.PodSpec{
			NodeName:      nodeName,
			RestartPolicy: corev1.RestartPolicyNever,
			Containers:    []corev1.Container{{Name: e2eDiagContainerName, Image: e2eDefaultDiagImage}},
		},
	}
	if err := suiteEnv.k8s.Create(context.Background(), pod); err != nil && !apierrors.IsAlreadyExists(err) {
		t.Fatalf("create diagnostic pod for job %s/%s: %v", job.Namespace, job.Name, err)
	}
	var fresh corev1.Pod
	if err := suiteEnv.k8s.Get(context.Background(), types.NamespacedName{
		Namespace: job.Namespace, Name: pod.Name,
	}, &fresh); err != nil {
		t.Fatalf("get diagnostic pod: %v", err)
	}
	return &fresh
}

func completeDiagJobWithPod(t *testing.T, job *batchv1.Job, nodeName string) {
	t.Helper()
	pod := createDiagPodForJob(t, job, nodeName)
	now := metav1.Now()
	pod.Status.Phase = corev1.PodSucceeded
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
		Name: e2eDiagContainerName,
		State: corev1.ContainerState{
			Terminated: &corev1.ContainerStateTerminated{
				ExitCode:  0,
				Reason:    "Completed",
				StartedAt: now,
			},
		},
	}}
	if err := suiteEnv.k8s.Status().Update(context.Background(), pod); err != nil {
		t.Fatalf("update diagnostic pod status: %v", err)
	}

	var fresh batchv1.Job
	if err := suiteEnv.k8s.Get(context.Background(), types.NamespacedName{
		Namespace: job.Namespace, Name: job.Name,
	}, &fresh); err != nil {
		t.Fatalf("get diagnostic job: %v", err)
	}
	fresh.Status.StartTime = &now
	fresh.Status.Succeeded = 1
	fresh.Status.CompletionTime = &now
	fresh.Status.Conditions = []batchv1.JobCondition{
		{Type: batchv1.JobSuccessCriteriaMet, Status: corev1.ConditionTrue},
		{Type: batchv1.JobComplete, Status: corev1.ConditionTrue},
	}
	if err := suiteEnv.k8s.Status().Update(context.Background(), &fresh); err != nil {
		t.Fatalf("update diagnostic job status: %v", err)
	}
}

func findDiagJobForNode(ns, nodeName string) (*batchv1.Job, bool) {
	var jobs batchv1.JobList
	if err := suiteEnv.k8s.List(context.Background(), &jobs, client.InNamespace(ns)); err != nil {
		return nil, false
	}
	for i := range jobs.Items {
		j := &jobs.Items[i]
		if !j.DeletionTimestamp.IsZero() {
			continue
		}
		if j.Labels[nodehealth.GoldenPeerRoleLabel] == "golden-peer-responder" {
			continue
		}
		if j.Annotations[nodehealth.NodeNameAnnotation] == nodeName {
			return j, true
		}
	}
	return nil, false
}

func defaultString(val, fallback string) string {
	if val != "" {
		return val
	}
	return fallback
}

type managerLaunchOpts struct {
	name                      string
	suite                     string
	diagNS                    string
	webhookSink               *webhookSink
	webhookTimeout            time.Duration
	webhookEvents             string
	reportTTL                 time.Duration
	enableDrain               bool
	drainTimeout              time.Duration
	drainPreGrace             time.Duration
	enableRemediation         bool
	enableEventBridge         bool
	eventBridgeAllowedNS      string
	enableFailover            bool
	failoverReservationTTL    time.Duration
	failoverStandbyTarget     int
	enableFailoverWebhook     bool
	failoverWebhookCertDir    string
	enableAutoVerify          bool
	autoClearHealthy          bool
	allowedImagePrefixes      string
	allowedHostPathPrefixes   string
	trustedReportSources      string
	requireDistinctNamespaces bool
	maxUnhealthyPercent       int
	maxUnhealthyMin           int
	maxSuspectedPercent       int
	maxSuspectedMin           int
	diagnosticImage           string
	diagnosticRunAsNonRoot    bool
	diagnosticHostNetwork     bool
	diagnosticAllowIPCLock    bool
	diagnosticStartTimeoutSec int64
	diagnosticImagePullGrace  int64
	diagnosticTimeoutSec      int64
	shardID                   int
	shardCount                int
	extraArgs                 []string
}

type startedManager struct {
	proc        *procHandle
	webhookPort int
}

func startNodeHealthManager(t *testing.T, opts managerLaunchOpts) *startedManager {
	t.Helper()
	probePort := reservePort(t)
	metricsPort := reservePort(t)

	maxUnhPct := opts.maxUnhealthyPercent
	if maxUnhPct == 0 {
		maxUnhPct = 50
	}
	maxUnhMin := opts.maxUnhealthyMin
	if maxUnhMin == 0 {
		maxUnhMin = 1
	}
	maxSusPct := opts.maxSuspectedPercent
	if maxSusPct == 0 {
		maxSusPct = -1
	}

	args := []string{
		fmt.Sprintf("--health-probe-bind-address=127.0.0.1:%d", probePort),
		fmt.Sprintf("--metrics-bind-address=127.0.0.1:%d", metricsPort),
		"--metrics-secure=false",
		"--leader-elect=false",
		fmt.Sprintf("--shard-selector=%s=%s", e2eSuiteLabelKey, opts.suite),
		fmt.Sprintf("--pool-selector=%s=%s", e2eSuiteLabelKey, opts.suite),
		fmt.Sprintf("--diagnostic-namespace=%s", opts.diagNS),
		fmt.Sprintf("--diagnostic-image=%s", defaultString(opts.diagnosticImage, e2eDefaultDiagImage)),
		fmt.Sprintf("--max-unhealthy-percent=%d", maxUnhPct),
		fmt.Sprintf("--max-unhealthy-min=%d", maxUnhMin),
		fmt.Sprintf("--max-suspected-percent=%d", maxSusPct),
		fmt.Sprintf("--max-suspected-min=%d", opts.maxSuspectedMin),
		fmt.Sprintf("--report-ttl=%s", opts.reportTTL.String()),
		fmt.Sprintf("--auto-clear-healthy=%t", opts.autoClearHealthy),
		fmt.Sprintf("--enable-auto-verify=%t", opts.enableAutoVerify),
		fmt.Sprintf("--enable-drain=%t", opts.enableDrain),
		fmt.Sprintf("--enable-remediation=%t", opts.enableRemediation),
		fmt.Sprintf("--enable-event-bridge=%t", opts.enableEventBridge),
		fmt.Sprintf("--enable-failover=%t", opts.enableFailover),
		fmt.Sprintf("--require-distinct-namespaces=%t", opts.requireDistinctNamespaces),
		fmt.Sprintf("--diagnostic-run-as-non-root=%t", opts.diagnosticRunAsNonRoot),
		fmt.Sprintf("--diagnostic-host-network=%t", opts.diagnosticHostNetwork),
		fmt.Sprintf("--diagnostic-allow-ipc-lock=%t", opts.diagnosticAllowIPCLock),
		"--cluster-name=e2e-cluster",
	}
	if opts.drainTimeout > 0 {
		args = append(args, fmt.Sprintf("--drain-timeout=%s", opts.drainTimeout))
	}
	if opts.drainPreGrace > 0 {
		args = append(args, fmt.Sprintf("--drain-pre-grace-period=%s", opts.drainPreGrace))
	}
	if opts.eventBridgeAllowedNS != "" {
		args = append(args, "--event-bridge-allowed-namespaces="+opts.eventBridgeAllowedNS)
	}
	if opts.failoverReservationTTL > 0 {
		args = append(args, fmt.Sprintf("--failover-reservation-ttl=%s", opts.failoverReservationTTL))
	}
	if opts.failoverStandbyTarget > 0 {
		args = append(args, fmt.Sprintf("--failover-standby-target-per-topology=%d", opts.failoverStandbyTarget))
	}
	var webhookPort int
	if opts.enableFailoverWebhook {
		webhookPort = reservePort(t)
		args = append(args,
			"--enable-failover-webhook=true",
			fmt.Sprintf("--failover-webhook-port=%d", webhookPort),
			"--failover-webhook-cert-dir="+opts.failoverWebhookCertDir,
		)
	}
	if opts.allowedImagePrefixes != "" {
		args = append(args, "--allowed-diagnostic-image-prefixes="+opts.allowedImagePrefixes)
	}
	if opts.allowedHostPathPrefixes != "" {
		args = append(args, "--allowed-diagnostic-hostpath-prefixes="+opts.allowedHostPathPrefixes)
	}
	if opts.trustedReportSources != "" {
		args = append(args, "--trusted-report-sources="+opts.trustedReportSources)
	}
	if opts.diagnosticStartTimeoutSec > 0 {
		args = append(args, fmt.Sprintf("--diagnostic-start-timeout-seconds=%d", opts.diagnosticStartTimeoutSec))
	}
	if opts.diagnosticImagePullGrace >= 0 {
		args = append(args, fmt.Sprintf("--diagnostic-image-pull-grace-seconds=%d", opts.diagnosticImagePullGrace))
	}
	if opts.diagnosticTimeoutSec > 0 {
		args = append(args, fmt.Sprintf("--diagnostic-timeout-seconds=%d", opts.diagnosticTimeoutSec))
	}
	if opts.shardCount > 1 {
		args = append(args,
			fmt.Sprintf("--shard-id=%d", opts.shardID),
			fmt.Sprintf("--shard-count=%d", opts.shardCount),
		)
	}
	if opts.webhookSink != nil {
		args = append(args,
			"--webhook-url="+opts.webhookSink.URL(),
			"--webhook-allow-http=true",
			"--webhook-allow-private-ips=true",
		)
		if opts.webhookSink.secretFile != "" {
			args = append(args, "--webhook-secret-file="+opts.webhookSink.secretFile)
		}
		if opts.webhookSink.authFile != "" {
			args = append(args, "--webhook-auth-header-file="+opts.webhookSink.authFile)
		}
		if opts.webhookTimeout > 0 {
			args = append(args, fmt.Sprintf("--webhook-timeout=%s", opts.webhookTimeout))
		}
		if opts.webhookEvents != "" {
			args = append(args, "--webhook-events="+opts.webhookEvents)
		}
	}
	args = append(args, opts.extraArgs...)

	name := defaultString(opts.name, "nodehealth-"+opts.suite)
	proc := startProcess(t, name, suiteEnv.managerBin, args, probePort, metricsPort)
	proc.waitReady(20 * time.Second)
	return &startedManager{proc: proc, webhookPort: webhookPort}
}

type stragglerLaunchOpts struct {
	name                string
	promURL             string
	promTimeout         time.Duration
	evalInterval        time.Duration
	consecutiveBreaches int
	minPeerNodes        int
	dryRun              bool
}

func startStragglerDetector(t *testing.T, opts stragglerLaunchOpts) *procHandle {
	t.Helper()
	probePort := reservePort(t)
	metricsPort := reservePort(t)
	evalInterval := opts.evalInterval
	if evalInterval <= 0 {
		evalInterval = 200 * time.Millisecond
	}
	promTimeout := opts.promTimeout
	if promTimeout <= 0 {
		promTimeout = 2 * time.Second
	}
	breaches := opts.consecutiveBreaches
	if breaches <= 0 {
		breaches = 2
	}
	minPeers := opts.minPeerNodes
	if minPeers <= 0 {
		minPeers = 4
	}
	args := []string{
		fmt.Sprintf("--health-probe-bind-address=127.0.0.1:%d", probePort),
		fmt.Sprintf("--metrics-bind-address=127.0.0.1:%d", metricsPort),
		"--metrics-secure=false",
		"--leader-elect=false",
		fmt.Sprintf("--dry-run=%t", opts.dryRun),
		"--prometheus-url=" + opts.promURL,
		fmt.Sprintf("--prometheus-timeout=%s", promTimeout),
		fmt.Sprintf("--eval-interval=%s", evalInterval),
		fmt.Sprintf("--consecutive-breaches=%d", breaches),
		fmt.Sprintf("--min-peer-nodes=%d", minPeers),
		"--min-workload-age=0s",
		"--min-peer-median-gpu-util=30",
	}
	proc := startProcess(t, defaultString(opts.name, "nodehealth-straggler"),
		suiteEnv.stragglerBin, args, probePort, metricsPort)
	proc.waitReady(20 * time.Second)
	return proc
}

func createPolicyWithCleanup(t *testing.T, pol *nhv1alpha1.NodeHealthPolicy) {
	t.Helper()
	if err := suiteEnv.k8s.Create(context.Background(), pol); err != nil {
		t.Fatalf("create policy %s: %v", pol.Name, err)
	}
	polName := pol.Name
	t.Cleanup(func() {
		var cur nhv1alpha1.NodeHealthPolicy
		if err := suiteEnv.k8s.Get(context.Background(), types.NamespacedName{Name: polName}, &cur); err == nil {
			_ = suiteEnv.k8s.Delete(context.Background(), &cur)
		}
	})
}

func registerFailoverMutatingWebhook(
	t *testing.T,
	name string,
	webhookPort int,
	caPEM []byte,
	targetNSLabelVal string,
) {
	t.Helper()
	podURL := fmt.Sprintf("https://127.0.0.1:%d%s", webhookPort, nodehealth.FailoverWebhookPath)
	tplURL := fmt.Sprintf("https://127.0.0.1:%d%s", webhookPort, nodehealth.FailoverTemplateWebhookPath)
	failPolicy := admissionregistrationv1.Fail
	sideEffects := admissionregistrationv1.SideEffectClassNone
	nsSel := &metav1.LabelSelector{
		MatchLabels: map[string]string{"e2e-webhook-scope": targetNSLabelVal},
	}

	mwc := &admissionregistrationv1.MutatingWebhookConfiguration{
		Name: name,
		Webhooks: []admissionregistrationv1.MutatingWebhook{
			{
				Name:                    "failover-pod.nodehealth.scclabs.dev",
				AdmissionReviewVersions: []string{"v1"},
				SideEffects:             &sideEffects,
				FailurePolicy:           &failPolicy,
				NamespaceSelector:       nsSel,
				ClientConfig: admissionregistrationv1.WebhookClientConfig{
					URL:      &podURL,
					CABundle: caPEM,
				},
				Rules: []admissionregistrationv1.RuleWithOperations{{
					Operations:  []admissionregistrationv1.OperationType{admissionregistrationv1.Create},
					APIGroups:   []string{""},
					APIVersions: []string{"v1"},
					Resources:   []string{"pods"},
				}},
			},
			{
				Name:                    "failover-template.nodehealth.scclabs.dev",
				AdmissionReviewVersions: []string{"v1"},
				SideEffects:             &sideEffects,
				FailurePolicy:           &failPolicy,
				NamespaceSelector:       nsSel,
				ClientConfig: admissionregistrationv1.WebhookClientConfig{
					URL:      &tplURL,
					CABundle: caPEM,
				},
				Rules: []admissionregistrationv1.RuleWithOperations{{
					Operations:  []admissionregistrationv1.OperationType{admissionregistrationv1.Create},
					APIGroups:   []string{"batch"},
					APIVersions: []string{"v1"},
					Resources:   []string{"jobs"},
				}},
			},
		},
	}
	if err := suiteEnv.k8s.Create(context.Background(), mwc); err != nil {
		t.Fatalf("create MutatingWebhookConfiguration %s: %v", name, err)
	}
	t.Cleanup(func() {
		_ = suiteEnv.k8s.Delete(context.Background(), mwc)
	})
}

func assertNoActiveJobsInNamespace(t *testing.T, ns string) {
	t.Helper()
	var jobs batchv1.JobList
	if err := suiteEnv.k8s.List(context.Background(), &jobs, client.InNamespace(ns)); err != nil {
		t.Fatalf("list jobs in %s: %v", ns, err)
	}
	for i := range jobs.Items {
		j := &jobs.Items[i]
		if j.DeletionTimestamp.IsZero() && j.Status.Succeeded == 0 && j.Status.Failed == 0 {
			t.Fatalf("found orphan active Job %s/%s (labels=%v)", ns, j.Name, j.Labels)
		}
	}
}
