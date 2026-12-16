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

// Command kubectl-nodehealth is a lightweight client-side kubectl plugin for
// inspecting NodeHealth pool status, verifying repaired nodes, toggling node
// exemptions, and filing manual NodeReports.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"slices"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/clientcmd"
	"sigs.k8s.io/controller-runtime/pkg/client"

	nhv1alpha1 "github.com/scclabs/nodehealth/api/v1alpha1"
	"github.com/scclabs/nodehealth/internal/nodehealth"
	"github.com/scclabs/nodehealth/internal/version"
)

type clientFactory func(kubeconfig, kubeContext string) (client.Client, error)

func buildScheme() *runtime.Scheme {
	s := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(s))
	utilruntime.Must(nhv1alpha1.AddToScheme(s))
	return s
}

func defaultClientFactory(kubeconfig, kubeContext string) (client.Client, error) {
	rules := clientcmd.NewDefaultClientConfigLoadingRules()
	if kubeconfig != "" {
		rules.ExplicitPath = kubeconfig
	}
	overrides := &clientcmd.ConfigOverrides{}
	if kubeContext != "" {
		overrides.CurrentContext = kubeContext
	}
	cfg, err := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(rules, overrides).ClientConfig()
	if err != nil {
		return nil, fmt.Errorf("load kubeconfig: %w", err)
	}
	return client.New(cfg, client.Options{Scheme: buildScheme()})
}

func main() {
	if err := run(context.Background(), os.Args[1:], defaultClientFactory, os.Stdout, os.Stderr, time.Now); err != nil {
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		os.Exit(1)
	}
}

func run(
	ctx context.Context,
	args []string,
	newClient clientFactory,
	stdout, stderr io.Writer,
	nowFn func() time.Time,
) error {
	root := flag.NewFlagSet("kubectl-nodehealth", flag.ContinueOnError)
	root.SetOutput(stderr)
	kubeconfig := root.String("kubeconfig", "", "Path to kubeconfig file.")
	kubeContext := root.String("context", "", "Kubeconfig context name.")
	if err := root.Parse(args); err != nil {
		return err
	}
	rest := root.Args()
	if len(rest) == 0 {
		printUsage(stdout)
		return nil
	}

	subcmd := rest[0]
	subArgs := rest[1:]
	if subcmd == "version" {
		_, _ = fmt.Fprintln(stdout, version.String())
		return nil
	}
	if subcmd == "help" || subcmd == "-h" || subcmd == "--help" {
		printUsage(stdout)
		return nil
	}

	cl, err := newClient(*kubeconfig, *kubeContext)
	if err != nil {
		return err
	}

	switch subcmd {
	case "status":
		return runStatus(ctx, cl, subArgs, stdout, stderr)
	case "verify":
		return runVerify(ctx, cl, subArgs, stdout, stderr, nowFn)
	case "exempt":
		return runExempt(ctx, cl, subArgs, stdout, stderr)
	case "report":
		return runReport(ctx, cl, subArgs, stdout, stderr, nowFn)
	default:
		return fmt.Errorf("unknown subcommand %q (supported: status, verify, exempt, report, version)", subcmd)
	}
}

func printUsage(w io.Writer) {
	_, _ = fmt.Fprint(w, `Usage: kubectl nodehealth [--kubeconfig PATH] [--context NAME] <command> [flags]

Commands:
  status   Show NodeHealthPolicy pool budgets and quarantined/exempt Nodes
  verify   Create an action=Verify NodeReport for a repaired Node
  exempt   Add or remove nodehealth.scclabs.dev/exempt=true on a Node
  report   Create a manual Suspected or Confirmed NodeReport
  version  Print build version information
`)
}

func runStatus(ctx context.Context, cl client.Client, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("status", flag.ContinueOnError)
	fs.SetOutput(stderr)
	policyFilter := fs.String("policy", "", "Filter output to a single NodeHealthPolicy name.")
	unhealthyKey := fs.String("unhealthy-taint-key", nodehealth.DefaultUnhealthyTaintKey, "Unhealthy taint key.")
	suspectedKey := fs.String("suspected-taint-key", nodehealth.DefaultSuspectedTaintKey, "Suspected taint key.")
	if err := fs.Parse(args); err != nil {
		return err
	}

	var policies nhv1alpha1.NodeHealthPolicyList
	if err := cl.List(ctx, &policies); err != nil {
		return fmt.Errorf("list NodeHealthPolicies: %w", err)
	}
	slices.SortFunc(policies.Items, func(a, b nhv1alpha1.NodeHealthPolicy) int {
		if a.Spec.Priority != b.Spec.Priority {
			if a.Spec.Priority > b.Spec.Priority {
				return -1
			}
			return 1
		}
		return strings.Compare(a.Name, b.Name)
	})

	_, _ = fmt.Fprintln(stdout, "POLICIES")
	pw := tabwriter.NewWriter(stdout, 0, 4, 2, ' ', 0)
	_, _ = fmt.Fprintln(pw, "NAME\tPRIORITY\tPOOL_NODES\tQUARANTINED\tBUDGET_LIMIT\tREADY")
	for i := range policies.Items {
		p := &policies.Items[i]
		if *policyFilter != "" && p.Name != *policyFilter {
			continue
		}
		ready := "Unknown"
		if c := meta.FindStatusCondition(p.Status.Conditions, "Ready"); c != nil {
			ready = string(c.Status)
		}
		_, _ = fmt.Fprintf(pw, "%s\t%d\t%d\t%d\t%d\t%s\n",
			p.Name, p.Spec.Priority, p.Status.PoolNodes, p.Status.QuarantinedNodes, p.Status.BudgetLimit, ready)
	}
	_ = pw.Flush()

	var nodes corev1.NodeList
	if err := cl.List(ctx, &nodes); err != nil {
		return fmt.Errorf("list Nodes: %w", err)
	}
	slices.SortFunc(nodes.Items, func(a, b corev1.Node) int {
		return strings.Compare(a.Name, b.Name)
	})

	_, _ = fmt.Fprintln(stdout, "\nQUARANTINED / EXEMPT NODES")
	nw := tabwriter.NewWriter(stdout, 0, 4, 2, ' ', 0)
	_, _ = fmt.Fprintln(nw, "NODE\tSTATE\tREASON\tSOURCE\tDRAIN_STATE\tEXEMPT\tQUARANTINED_AT")
	for i := range nodes.Items {
		n := &nodes.Items[i]
		isUnhealthy := nodehealth.HasTaint(n, *unhealthyKey)
		isSuspected := nodehealth.HasTaint(n, *suspectedKey)
		isExempt := nodehealth.IsExemptNode(n)
		if !isUnhealthy && !isSuspected && !isExempt {
			continue
		}
		state := "healthy"
		switch {
		case isUnhealthy && isSuspected:
			state = "unhealthy,suspected"
		case isUnhealthy:
			state = "unhealthy"
		case isSuspected:
			state = "suspected"
		}
		_, _ = fmt.Fprintf(nw, "%s\t%s\t%s\t%s\t%s\t%t\t%s\n",
			n.Name,
			state,
			dashIfEmpty(n.Annotations[nodehealth.QuarantineReasonAnnotation]),
			dashIfEmpty(n.Annotations[nodehealth.QuarantineSourceAnnotation]),
			dashIfEmpty(n.Annotations[nodehealth.DrainStateAnnotation]),
			isExempt,
			dashIfEmpty(n.Annotations[nodehealth.QuarantinedAtAnnotation]),
		)
	}
	_ = nw.Flush()
	return nil
}

func runVerify(
	ctx context.Context,
	cl client.Client,
	args []string,
	stdout, stderr io.Writer,
	nowFn func() time.Time,
) error {
	fs := flag.NewFlagSet("verify", flag.ContinueOnError)
	fs.SetOutput(stderr)
	reason := fs.String("reason", "PostRepairVerify", "Verification reason.")
	source := fs.String("source", "kubectl-nodehealth", "Report source label.")
	watch := fs.Bool("watch", false, "Wait until the Verify NodeReport reaches a terminal phase.")
	timeout := fs.Duration("timeout", 10*time.Minute, "Maximum wait time when --watch is enabled.")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 1 {
		return errors.New("usage: kubectl nodehealth verify [flags] <node-name>")
	}
	nodeName := fs.Arg(0)

	ts := strconv.FormatInt(nowFn().Unix(), 36)
	repName := fmt.Sprintf("verify-%s-%s", sanitizeReportNamePart(nodeName), ts)
	if len(repName) > 63 {
		repName = repName[:63]
		repName = strings.TrimRight(repName, "-")
	}
	rep := &nhv1alpha1.NodeReport{
		Name: repName,
		Spec: nhv1alpha1.NodeReportSpec{
			NodeName: nodeName,
			Action:   nhv1alpha1.ActionVerify,
			Reason:   *reason,
			Source:   *source,
		},
	}
	if err := cl.Create(ctx, rep); err != nil {
		return fmt.Errorf("create Verify NodeReport: %w", err)
	}
	_, _ = fmt.Fprintf(stdout, "Created Verify NodeReport %s for node %s\n", rep.Name, nodeName)
	if !*watch {
		return nil
	}

	watchCtx, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()

	var lastPhase nhv1alpha1.NodeReportPhase
	for {
		var cur nhv1alpha1.NodeReport
		if err := cl.Get(watchCtx, types.NamespacedName{Name: rep.Name}, &cur); err != nil {
			return fmt.Errorf("get NodeReport %s: %w", rep.Name, err)
		}
		if cur.Status.Phase != lastPhase && cur.Status.Phase != "" {
			lastPhase = cur.Status.Phase
			_, _ = fmt.Fprintf(stdout, "Phase=%s Message=%s\n", cur.Status.Phase, cur.Status.Message)
		}
		if cur.Status.Phase.IsTerminal() {
			for _, m := range cur.Status.Metrics {
				_, _ = fmt.Fprintf(stdout, "Metric %s=%s %s\n", m.Name, m.Value, m.Unit)
			}
			if cur.Status.Phase != nhv1alpha1.ReportPhaseCleared {
				return fmt.Errorf("verification ended in phase %s: %s", cur.Status.Phase, cur.Status.Message)
			}
			return nil
		}
		select {
		case <-watchCtx.Done():
			return fmt.Errorf("timed out waiting for Verify NodeReport %s: %w", rep.Name, watchCtx.Err())
		case <-ticker.C:
		}
	}
}

func runExempt(ctx context.Context, cl client.Client, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("exempt", flag.ContinueOnError)
	fs.SetOutput(stderr)
	remove := fs.Bool("remove", false, "Remove the exemption annotation instead of adding it.")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 1 {
		return errors.New("usage: kubectl nodehealth exempt [--remove] <node-name>")
	}
	nodeName := fs.Arg(0)

	var node corev1.Node
	if err := cl.Get(ctx, types.NamespacedName{Name: nodeName}, &node); err != nil {
		return fmt.Errorf("get Node %s: %w", nodeName, err)
	}
	orig := node.DeepCopy()
	if *remove {
		delete(node.Annotations, nodehealth.ExemptAnnotation)
	} else {
		if node.Annotations == nil {
			node.Annotations = make(map[string]string, 1)
		}
		node.Annotations[nodehealth.ExemptAnnotation] = "true"
	}
	if err := cl.Patch(ctx, &node, client.MergeFrom(orig)); err != nil {
		return fmt.Errorf("patch Node %s: %w", nodeName, err)
	}
	if *remove {
		_, _ = fmt.Fprintf(stdout, "Removed exemption annotation from node %s\n", nodeName)
	} else {
		_, _ = fmt.Fprintf(stdout, "Added %s=true on node %s\n", nodehealth.ExemptAnnotation, nodeName)
	}
	return nil
}

func runReport(
	ctx context.Context,
	cl client.Client,
	args []string,
	stdout, stderr io.Writer,
	nowFn func() time.Time,
) error {
	fs := flag.NewFlagSet("report", flag.ContinueOnError)
	fs.SetOutput(stderr)
	reason := fs.String("reason", "", "Machine-readable fault reason (required).")
	severity := fs.String("severity", string(nhv1alpha1.SeveritySuspected), "Severity: Suspected or Confirmed.")
	taskRef := fs.String("task-ref", "", "Workload task reference (e.g. namespace/job).")
	source := fs.String("source", "kubectl-nodehealth", "Report source label.")
	evidence := fs.String("evidence", "", "Optional diagnostic evidence.")
	skipDiag := fs.Bool("skip-diagnostic", false, "Skip active diagnostics when severity is Confirmed.")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 1 || strings.TrimSpace(*reason) == "" {
		return errors.New("usage: kubectl nodehealth report --reason <reason> [flags] <node-name>")
	}
	nodeName := fs.Arg(0)
	sev := nhv1alpha1.NodeReportSeverity(*severity)
	if sev != nhv1alpha1.SeveritySuspected && sev != nhv1alpha1.SeverityConfirmed {
		return fmt.Errorf("invalid --severity %q: must be Suspected or Confirmed", *severity)
	}

	ts := strconv.FormatInt(nowFn().Unix(), 36)
	repName := fmt.Sprintf("report-%s-%s", sanitizeReportNamePart(nodeName), ts)
	if len(repName) > 63 {
		repName = repName[:63]
		repName = strings.TrimRight(repName, "-")
	}
	rep := &nhv1alpha1.NodeReport{
		Name: repName,
		Spec: nhv1alpha1.NodeReportSpec{
			NodeName:       nodeName,
			Severity:       sev,
			Reason:         strings.TrimSpace(*reason),
			TaskRef:        strings.TrimSpace(*taskRef),
			Source:         strings.TrimSpace(*source),
			Evidence:       strings.TrimSpace(*evidence),
			Action:         nhv1alpha1.ActionReport,
			SkipDiagnostic: *skipDiag,
		},
	}
	if err := cl.Create(ctx, rep); err != nil {
		return fmt.Errorf("create NodeReport: %w", err)
	}
	_, _ = fmt.Fprintf(stdout, "Created NodeReport %s for node %s (severity=%s, reason=%s)\n",
		rep.Name, nodeName, rep.Spec.Severity, rep.Spec.Reason)
	return nil
}

func dashIfEmpty(s string) string {
	if s == "" {
		return "-"
	}
	return s
}

func sanitizeReportNamePart(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	for i := range len(s) {
		c := s[i]
		if (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '-' {
			b.WriteByte(c)
		} else if c >= 'A' && c <= 'Z' {
			b.WriteByte(c + ('a' - 'A'))
		} else {
			b.WriteByte('-')
		}
	}
	res := strings.Trim(b.String(), "-")
	if res == "" {
		return "node"
	}
	return res
}
