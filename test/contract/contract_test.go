//go:build contract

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

package contract

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	nhv1alpha1 "github.com/scclabs/nodehealth/api/v1alpha1"
)

var k8sClient client.Client

func TestMain(m *testing.M) { os.Exit(run(m)) }

func run(m *testing.M) int {
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		fmt.Fprintln(os.Stderr, "KUBEBUILDER_ASSETS is not set; run through `make test-contract`")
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

	s := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(s))
	utilruntime.Must(nhv1alpha1.AddToScheme(s))
	k8sClient, err = client.New(cfg, client.Options{Scheme: s})
	if err != nil {
		fmt.Fprintln(os.Stderr, "Failed to build client:", err)
		return 1
	}
	return m.Run()
}

func ctx(t *testing.T) context.Context {
	t.Helper()
	c, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	return c
}

func TestNodeReportDefaultsAndValidation(t *testing.T) {
	u := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": nhv1alpha1.GroupVersion.String(),
		"kind":       "NodeReport",
		"metadata":   map[string]any{"name": "defaulted-report"},
		"spec": map[string]any{
			"nodeName": "gn-1",
			"reason":   "NCCLTimeout",
		},
	}}
	if err := k8sClient.Create(ctx(t), u); err != nil {
		t.Fatalf("create minimal NodeReport: %v", err)
	}
	var got nhv1alpha1.NodeReport
	if err := k8sClient.Get(ctx(t), client.ObjectKey{Name: "defaulted-report"}, &got); err != nil {
		t.Fatalf("get NodeReport: %v", err)
	}
	if got.Spec.Severity != nhv1alpha1.SeveritySuspected {
		t.Fatalf("spec.severity defaulted to %q, want Suspected", got.Spec.Severity)
	}

	rejects := []struct {
		name string
		spec map[string]any
	}{
		{"empty nodeName", map[string]any{"nodeName": "", "reason": "NCCLTimeout"}},
		{"invalid nodeName uppercase", map[string]any{"nodeName": "GN-1", "reason": "NCCLTimeout"}},
		{"invalid nodeName slash", map[string]any{"nodeName": "ns/gn-1", "reason": "NCCLTimeout"}},
		{"empty reason", map[string]any{"nodeName": "gn-1", "reason": ""}},
		{"invalid severity", map[string]any{"nodeName": "gn-1", "reason": "Xid", "severity": "Critical"}},
		{"evidence too long", map[string]any{"nodeName": "gn-1", "reason": "Xid", "evidence": strings.Repeat("x", 2049)}},
	}
	for i, tc := range rejects {
		t.Run(tc.name, func(t *testing.T) {
			bad := &unstructured.Unstructured{Object: map[string]any{
				"apiVersion": nhv1alpha1.GroupVersion.String(),
				"kind":       "NodeReport",
				"metadata":   map[string]any{"name": fmt.Sprintf("bad-%d", i)},
				"spec":       tc.spec,
			}}
			err := k8sClient.Create(ctx(t), bad)
			if err == nil || !apierrors.IsInvalid(err) {
				t.Fatalf("got err = %v, want Invalid", err)
			}
		})
	}

	// Verify spec immutability prevents cross-node tampering or severity escalation after creation.
	got.Spec.NodeName = "gn-2"
	if err := k8sClient.Update(ctx(t), &got); err == nil || !apierrors.IsInvalid(err) {
		t.Fatalf("expected Invalid error when mutating spec.nodeName, got %v", err)
	}
	// Re-fetch and verify status updates still succeed.
	if err := k8sClient.Get(ctx(t), client.ObjectKey{Name: "defaulted-report"}, &got); err != nil {
		t.Fatalf("re-get NodeReport: %v", err)
	}
	got.Status.Phase = nhv1alpha1.ReportPhasePending
	if err := k8sClient.Status().Update(ctx(t), &got); err != nil {
		t.Fatalf("status update failed on immutable-spec NodeReport: %v", err)
	}
}
