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
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/apimachinery/pkg/util/validation"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/clientcmd"
	"sigs.k8s.io/controller-runtime/pkg/client"

	nhv1alpha1 "github.com/scclabs/nodehealth/api/v1alpha1"
	"github.com/scclabs/nodehealth/internal/nodehealth"
	"github.com/scclabs/nodehealth/internal/version"
)

const statusListPageSize = 500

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
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:], defaultClientFactory, os.Stdout, os.Stderr, time.Now); err != nil {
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
	root.Usage = func() { printUsage(stdout) }
	kubeconfig := root.String("kubeconfig", "", "Path to kubeconfig file.")
	kubeContext := root.String("context", "", "Kubeconfig context name.")
	if err := root.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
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
	case "patrol":
		return runPatrol(ctx, cl, subArgs, stdout, stderr, nowFn)
	case "retry":
		return runRetry(ctx, cl, subArgs, stdout, stderr, nowFn)
	case "exempt":
		return runExempt(ctx, cl, subArgs, stdout, stderr)
	case "report":
		return runReport(ctx, cl, subArgs, stdout, stderr, nowFn)
	default:
		return fmt.Errorf(
			"unknown subcommand %q (supported: status, verify, patrol, retry, exempt, report, version)", subcmd)
	}
}

func printUsage(w io.Writer) {
	_, _ = fmt.Fprint(w, `Usage: kubectl nodehealth [--kubeconfig PATH] [--context NAME] <command> [flags]

Commands:
  status   Show NodeHealthPolicy pool budgets and quarantined/exempt Nodes
  verify   Create an action=Verify NodeReport for a repaired Node
  patrol   Create an action=Patrol NodeReport for a healthy idle Node
  retry    Clear manual-intervention hold on a suspected Node and re-run diagnostics
  exempt   Add or remove nodehealth.scclabs.dev/exempt=true on a Node
  report   Create a manual Suspected or Confirmed NodeReport
  version  Print build version information
`)
}

type statusPolicySummary struct {
	Name                 string `json:"name"`
	Priority             int32  `json:"priority"`
	PoolNodes            int32  `json:"poolNodes"`
	Quarantined          int32  `json:"quarantined"`
	Unhealthy            int32  `json:"unhealthy,omitempty"`
	Suspected            int32  `json:"suspected,omitempty"`
	BudgetLimit          int32  `json:"budgetLimit"`
	SuspectedBudgetLimit int32  `json:"suspectedBudgetLimit,omitempty"`
	Ready                string `json:"ready"`
}

type statusNodeSummary struct {
	Node               string `json:"node"`
	State              string `json:"state"`
	Reason             string `json:"reason,omitempty"`
	Source             string `json:"source,omitempty"`
	ManualIntervention string `json:"manualIntervention,omitempty"`
	DrainState         string `json:"drainState,omitempty"`
	ReservedFor        string `json:"reservedFor,omitempty"`
	ReservedUntil      string `json:"reservedUntil,omitempty"`
	Exempt             bool   `json:"exempt"`
	QuarantinedAt      string `json:"quarantinedAt,omitempty"`
}

type statusOutput struct {
	Policies []statusPolicySummary `json:"policies"`
	Nodes    []statusNodeSummary   `json:"nodes"`
}

func runStatus(ctx context.Context, cl client.Client, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("status", flag.ContinueOnError)
	fs.SetOutput(stderr)
	policyFilter := fs.String("policy", "", "Filter output to a single NodeHealthPolicy name.")
	selectorStr := fs.String("selector", "",
		"Optional Kubernetes label selector for Nodes (e.g. 'node-role.kubernetes.io/gpu=true').")
	shortSel := fs.String("l", "", "Shorthand for --selector.")
	outputFmt := fs.String("output", "table", "Output format: table or json.")
	shortOut := fs.String("o", "", "Shorthand for --output.")
	unhealthyKey := fs.String("unhealthy-taint-key", nodehealth.DefaultUnhealthyTaintKey, "Unhealthy taint key.")
	suspectedKey := fs.String("suspected-taint-key", nodehealth.DefaultSuspectedTaintKey, "Suspected taint key.")
	standbyKey := fs.String("standby-taint-key", nodehealth.DefaultStandbyTaintKey, "Standby taint key.")
	reservedKey := fs.String("reserved-taint-key", nodehealth.DefaultReservedTaintKey, "Reserved standby taint key.")
	if err := parseInterspersedFlags(fs, args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() != 0 {
		return errors.New("usage: kubectl nodehealth status [flags]")
	}
	rawSelector := strings.TrimSpace(*selectorStr)
	if rawSelector == "" {
		rawSelector = strings.TrimSpace(*shortSel)
	}
	var nodeSel labels.Selector
	if rawSelector != "" {
		var err error
		nodeSel, err = labels.Parse(rawSelector)
		if err != nil {
			return fmt.Errorf("invalid --selector %q: %w", rawSelector, err)
		}
	}
	outFmt := strings.ToLower(strings.TrimSpace(*outputFmt))
	if *shortOut != "" {
		outFmt = strings.ToLower(strings.TrimSpace(*shortOut))
	}
	if outFmt != "table" && outFmt != "json" {
		return fmt.Errorf("invalid --output %q: must be table or json", outFmt)
	}

	policies, err := collectStatusPolicies(ctx, cl, *policyFilter)
	if err != nil {
		return err
	}
	nodes, err := collectStatusNodes(ctx, cl, nodeSel, *unhealthyKey, *suspectedKey, *standbyKey, *reservedKey)
	if err != nil {
		return err
	}
	result := statusOutput{Policies: policies, Nodes: nodes}

	if outFmt == "json" {
		enc := json.NewEncoder(stdout)
		enc.SetIndent("", "  ")
		return enc.Encode(result)
	}
	renderStatusTable(stdout, result)
	return nil
}

func collectStatusPolicies(ctx context.Context, cl client.Client, policyFilter string) ([]statusPolicySummary, error) {
	var policies nhv1alpha1.NodeHealthPolicyList
	if err := cl.List(ctx, &policies); err != nil {
		return nil, fmt.Errorf("list NodeHealthPolicies: %w", err)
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

	out := make([]statusPolicySummary, 0, len(policies.Items))
	for i := range policies.Items {
		p := &policies.Items[i]
		if policyFilter != "" && p.Name != policyFilter {
			continue
		}
		ready := "Unknown"
		if c := meta.FindStatusCondition(p.Status.Conditions, "Ready"); c != nil {
			ready = string(c.Status)
		}
		out = append(out, statusPolicySummary{
			Name:                 p.Name,
			Priority:             p.Spec.Priority,
			PoolNodes:            p.Status.PoolNodes,
			Quarantined:          p.Status.QuarantinedNodes,
			Unhealthy:            p.Status.UnhealthyNodes,
			Suspected:            p.Status.SuspectedNodes,
			BudgetLimit:          p.Status.BudgetLimit,
			SuspectedBudgetLimit: p.Status.SuspectedBudgetLimit,
			Ready:                ready,
		})
	}
	return out, nil
}

func collectStatusNodes(
	ctx context.Context,
	cl client.Client,
	nodeSel labels.Selector,
	unhealthyKey, suspectedKey, standbyKey, reservedKey string,
) ([]statusNodeSummary, error) {
	out := []statusNodeSummary{}
	var continueToken string
	for {
		var nodes corev1.NodeList
		opts := []client.ListOption{client.Limit(statusListPageSize)}
		if nodeSel != nil {
			opts = append(opts, client.MatchingLabelsSelector{Selector: nodeSel})
		}
		if continueToken != "" {
			opts = append(opts, client.Continue(continueToken))
		}
		if err := cl.List(ctx, &nodes, opts...); err != nil {
			return nil, fmt.Errorf("list Nodes: %w", err)
		}
		for i := range nodes.Items {
			n := &nodes.Items[i]
			isUnhealthy := nodehealth.HasTaint(n, unhealthyKey)
			isSuspected := nodehealth.HasTaint(n, suspectedKey)
			isStandby := nodehealth.HasTaint(n, standbyKey)
			reservedFor, isReserved := nodehealth.TaintValue(n, reservedKey)
			isExempt := nodehealth.IsExemptNode(n)
			manualReason := nodehealth.ManualInterventionReason(n)
			if !isUnhealthy && !isSuspected && !isStandby && !isReserved && !isExempt && manualReason == "" {
				continue
			}
			var states []string
			if isUnhealthy {
				states = append(states, "unhealthy")
			}
			if isSuspected {
				states = append(states, "suspected")
			}
			if isReserved {
				states = append(states, "reserved")
			} else if isStandby {
				states = append(states, "standby")
			}
			state := "healthy"
			if len(states) > 0 {
				state = strings.Join(states, ",")
			}
			out = append(out, statusNodeSummary{
				Node:               n.Name,
				State:              state,
				Reason:             n.Annotations[nodehealth.QuarantineReasonAnnotation],
				Source:             n.Annotations[nodehealth.QuarantineSourceAnnotation],
				ManualIntervention: manualReason,
				DrainState:         n.Annotations[nodehealth.DrainStateAnnotation],
				ReservedFor:        reservedFor,
				ReservedUntil:      n.Annotations[nodehealth.ReservedUntilAnnotation],
				Exempt:             isExempt,
				QuarantinedAt:      n.Annotations[nodehealth.QuarantinedAtAnnotation],
			})
		}
		if nodes.Continue == "" {
			break
		}
		continueToken = nodes.Continue
	}
	slices.SortFunc(out, func(a, b statusNodeSummary) int {
		return strings.Compare(a.Node, b.Node)
	})
	return out, nil
}

func renderStatusTable(stdout io.Writer, result statusOutput) {
	_, _ = fmt.Fprintln(stdout, "POLICIES")
	pw := tabwriter.NewWriter(stdout, 0, 4, 2, ' ', 0)
	_, _ = fmt.Fprintln(pw, "NAME\tPRIORITY\tPOOL_NODES\tQUARANTINED\tBUDGET_LIMIT\tSUSPECTED_LIMIT\tREADY")
	for _, p := range result.Policies {
		_, _ = fmt.Fprintf(pw, "%s\t%d\t%d\t%d\t%d\t%d\t%s\n",
			p.Name, p.Priority, p.PoolNodes, p.Quarantined, p.BudgetLimit, p.SuspectedBudgetLimit, p.Ready)
	}
	_ = pw.Flush()

	_, _ = fmt.Fprintln(stdout, "\nQUARANTINED / STANDBY / EXEMPT NODES")
	nw := tabwriter.NewWriter(stdout, 0, 4, 2, ' ', 0)
	_, _ = fmt.Fprintln(nw,
		"NODE\tSTATE\tREASON\tSOURCE\tMANUAL_INTERVENTION\tDRAIN_STATE\tRESERVED_FOR\tRESERVED_UNTIL\tEXEMPT\tQUARANTINED_AT")
	for _, n := range result.Nodes {
		_, _ = fmt.Fprintf(nw, "%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%t\t%s\n",
			n.Node,
			n.State,
			dashIfEmpty(n.Reason),
			dashIfEmpty(n.Source),
			dashIfEmpty(n.ManualIntervention),
			dashIfEmpty(n.DrainState),
			dashIfEmpty(n.ReservedFor),
			dashIfEmpty(n.ReservedUntil),
			n.Exempt,
			dashIfEmpty(n.QuarantinedAt),
		)
	}
	_ = nw.Flush()
}

func runVerify(
	ctx context.Context,
	cl client.Client,
	args []string,
	stdout, stderr io.Writer,
	nowFn func() time.Time,
) error {
	return runActionDiagnostic(
		ctx, cl, args,
		"verify", nhv1alpha1.ActionVerify, "PostRepairVerify", "Verify", "verification",
		stdout, stderr, nowFn,
	)
}

func runPatrol(
	ctx context.Context,
	cl client.Client,
	args []string,
	stdout, stderr io.Writer,
	nowFn func() time.Time,
) error {
	return runActionDiagnostic(
		ctx, cl, args,
		"patrol", nhv1alpha1.ActionPatrol, "IdlePatrol", "Patrol", "patrol",
		stdout, stderr, nowFn,
	)
}

func runActionDiagnostic(
	ctx context.Context,
	cl client.Client,
	args []string,
	cmdName string,
	action nhv1alpha1.NodeReportAction,
	defaultReason, actionLabel, noun string,
	stdout, stderr io.Writer,
	nowFn func() time.Time,
) error {
	fs := flag.NewFlagSet(cmdName, flag.ContinueOnError)
	fs.SetOutput(stderr)
	reason := fs.String("reason", defaultReason, fmt.Sprintf("%s reason.", actionLabel))
	source := fs.String("source", "kubectl-nodehealth", "Report source label.")
	watch := fs.Bool("watch", false, fmt.Sprintf("Wait until the %s NodeReport reaches a terminal phase.", actionLabel))
	timeout := fs.Duration("timeout", 10*time.Minute, "Maximum wait time when --watch is enabled.")
	if err := parseInterspersedFlags(fs, args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() != 1 {
		return fmt.Errorf("usage: kubectl nodehealth %s [flags] <node-name>", cmdName)
	}
	trimmedReason := strings.TrimSpace(*reason)
	if trimmedReason == "" {
		return errors.New("--reason must not be empty")
	}
	nodeName := fs.Arg(0)
	if errs := validation.IsDNS1123Subdomain(nodeName); len(errs) > 0 {
		return fmt.Errorf("invalid node name %q: %s", nodeName, strings.Join(errs, "; "))
	}

	ts := strconv.FormatInt(nowFn().Unix(), 36)
	repName := nodehealth.FormatReportName(cmdName, nodeName, ts)
	rep := &nhv1alpha1.NodeReport{
		Name: repName,
		Spec: nhv1alpha1.NodeReportSpec{
			NodeName: nodeName,
			Action:   action,
			Reason:   trimmedReason,
			Source:   strings.TrimSpace(*source),
		},
	}
	if err := cl.Create(ctx, rep); err != nil {
		return fmt.Errorf("create %s NodeReport: %w", actionLabel, err)
	}
	_, _ = fmt.Fprintf(stdout, "Created %s NodeReport %s for node %s\n", actionLabel, rep.Name, nodeName)
	if !*watch {
		return nil
	}
	return watchReport(ctx, cl, rep.Name, actionLabel, noun, *timeout, stdout, stderr)
}

func runRetry(
	ctx context.Context,
	cl client.Client,
	args []string,
	stdout, stderr io.Writer,
	nowFn func() time.Time,
) error {
	fs := flag.NewFlagSet("retry", flag.ContinueOnError)
	fs.SetOutput(stderr)
	reason := fs.String("reason", "ManualRetry", "Diagnostic retry reason.")
	source := fs.String("source", "kubectl-nodehealth", "Report source label.")
	unhealthyKey := fs.String("unhealthy-taint-key", nodehealth.DefaultUnhealthyTaintKey, "Unhealthy taint key.")
	suspectedKey := fs.String("suspected-taint-key", nodehealth.DefaultSuspectedTaintKey, "Suspected taint key.")
	force := fs.Bool("force", false, "Allow retry even if the node does not hold the suspected taint.")
	watch := fs.Bool("watch", false, "Wait until the retry NodeReport reaches a terminal phase.")
	timeout := fs.Duration("timeout", 10*time.Minute, "Maximum wait time when --watch is enabled.")
	if err := parseInterspersedFlags(fs, args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() != 1 {
		return errors.New("usage: kubectl nodehealth retry [flags] <node-name>")
	}
	reasonExplicit := false
	fs.Visit(func(f *flag.Flag) {
		if f.Name == "reason" {
			reasonExplicit = true
		}
	})
	trimmedReason := strings.TrimSpace(*reason)
	if reasonExplicit && trimmedReason == "" {
		return errors.New("--reason must not be empty")
	}
	nodeName := fs.Arg(0)
	if errs := validation.IsDNS1123Subdomain(nodeName); len(errs) > 0 {
		return fmt.Errorf("invalid node name %q: %s", nodeName, strings.Join(errs, "; "))
	}

	var node corev1.Node
	if err := cl.Get(ctx, types.NamespacedName{Name: nodeName}, &node); err != nil {
		return fmt.Errorf("get Node %s: %w", nodeName, err)
	}
	if nodehealth.HasTaint(&node, *unhealthyKey) {
		return fmt.Errorf(
			"node %s holds permanent taint %s; use 'kubectl nodehealth verify %s' instead",
			nodeName, *unhealthyKey, nodeName)
	}
	if !*force && !nodehealth.HasTaint(&node, *suspectedKey) && !nodehealth.NeedsManualIntervention(&node) {
		return fmt.Errorf(
			"node %s does not hold suspected taint %s or manual-intervention annotation; "+
				"use 'kubectl nodehealth patrol %s' for healthy nodes or pass --force",
			nodeName, *suspectedKey, nodeName)
	}

	effectiveReason := trimmedReason
	if !reasonExplicit {
		if origReason := strings.TrimSpace(node.Annotations[nodehealth.QuarantineReasonAnnotation]); origReason != "" {
			effectiveReason = origReason
		}
	}
	if effectiveReason == "" {
		effectiveReason = "ManualRetry"
	}

	orig := node.DeepCopy()
	if nodehealth.ClearManualInterventionAnnotation(&node) {
		if err := cl.Patch(ctx, &node, client.MergeFromWithOptions(orig, client.MergeFromWithOptimisticLock{})); err != nil {
			return fmt.Errorf("clear manual-intervention annotation on Node %s: %w", nodeName, err)
		}
		_, _ = fmt.Fprintf(stdout, "Cleared %s from node %s\n", nodehealth.ManualInterventionAnnotation, nodeName)
	}

	ts := strconv.FormatInt(nowFn().Unix(), 36)
	repName := nodehealth.FormatReportName("retry", nodeName, ts)
	rep := &nhv1alpha1.NodeReport{
		Name: repName,
		Spec: nhv1alpha1.NodeReportSpec{
			NodeName:       nodeName,
			Action:         nhv1alpha1.ActionReport,
			Severity:       nhv1alpha1.SeverityConfirmed,
			SkipDiagnostic: false,
			Reason:         effectiveReason,
			Source:         strings.TrimSpace(*source),
		},
	}
	if err := cl.Create(ctx, rep); err != nil {
		return fmt.Errorf("create retry NodeReport: %w", err)
	}
	_, _ = fmt.Fprintf(stdout, "Created Retry NodeReport %s for node %s\n", rep.Name, nodeName)
	if !*watch {
		return nil
	}
	return watchReport(ctx, cl, rep.Name, "Retry", "diagnostic retry", *timeout, stdout, stderr)
}

func watchReport(
	ctx context.Context,
	cl client.Client,
	repName, actionLabel, noun string,
	timeout time.Duration,
	stdout, stderr io.Writer,
) error {
	watchCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()

	var lastPhase nhv1alpha1.NodeReportPhase
	for {
		var cur nhv1alpha1.NodeReport
		if err := cl.Get(watchCtx, types.NamespacedName{Name: repName}, &cur); err != nil {
			if apierrors.IsNotFound(err) || watchCtx.Err() != nil {
				return fmt.Errorf("get NodeReport %s: %w", repName, err)
			}
			_, _ = fmt.Fprintf(stderr, "Warning: transient error polling NodeReport %s: %v\n", repName, err)
		} else {
			if cur.Status.Phase != lastPhase && cur.Status.Phase != "" {
				lastPhase = cur.Status.Phase
				_, _ = fmt.Fprintf(stdout, "Phase=%s Message=%s\n", cur.Status.Phase, cur.Status.Message)
			}
			if cur.Status.Phase.IsTerminal() {
				for _, m := range cur.Status.Metrics {
					_, _ = fmt.Fprintf(stdout, "Metric %s=%s %s\n", m.Name, m.Value, m.Unit)
				}
				if cur.Status.Phase != nhv1alpha1.ReportPhaseCleared {
					return fmt.Errorf("%s ended in phase %s: %s", noun, cur.Status.Phase, cur.Status.Message)
				}
				return nil
			}
		}
		select {
		case <-watchCtx.Done():
			return fmt.Errorf("timed out waiting for %s NodeReport %s: %w", actionLabel, repName, watchCtx.Err())
		case <-ticker.C:
		}
	}
}

func runExempt(ctx context.Context, cl client.Client, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("exempt", flag.ContinueOnError)
	fs.SetOutput(stderr)
	remove := fs.Bool("remove", false, "Remove the exemption annotation instead of adding it.")
	if err := parseInterspersedFlags(fs, args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() != 1 {
		return errors.New("usage: kubectl nodehealth exempt [--remove] <node-name>")
	}
	nodeName := fs.Arg(0)
	if errs := validation.IsDNS1123Subdomain(nodeName); len(errs) > 0 {
		return fmt.Errorf("invalid node name %q: %s", nodeName, strings.Join(errs, "; "))
	}

	var node corev1.Node
	if err := cl.Get(ctx, types.NamespacedName{Name: nodeName}, &node); err != nil {
		return fmt.Errorf("get Node %s: %w", nodeName, err)
	}
	orig := node.DeepCopy()
	changed := false
	if *remove {
		if _, exists := node.Annotations[nodehealth.ExemptAnnotation]; exists {
			delete(node.Annotations, nodehealth.ExemptAnnotation)
			changed = true
		}
	} else {
		if node.Annotations[nodehealth.ExemptAnnotation] != "true" {
			if node.Annotations == nil {
				node.Annotations = make(map[string]string, 1)
			}
			node.Annotations[nodehealth.ExemptAnnotation] = "true"
			changed = true
		}
	}
	if changed {
		if err := cl.Patch(ctx, &node, client.MergeFromWithOptions(orig, client.MergeFromWithOptimisticLock{})); err != nil {
			return fmt.Errorf("patch Node %s: %w", nodeName, err)
		}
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
	if err := parseInterspersedFlags(fs, args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() != 1 || strings.TrimSpace(*reason) == "" {
		return errors.New("usage: kubectl nodehealth report --reason <reason> [flags] <node-name>")
	}
	nodeName := fs.Arg(0)
	if errs := validation.IsDNS1123Subdomain(nodeName); len(errs) > 0 {
		return fmt.Errorf("invalid node name %q: %s", nodeName, strings.Join(errs, "; "))
	}
	sev := nhv1alpha1.NodeReportSeverity(*severity)
	if sev != nhv1alpha1.SeveritySuspected && sev != nhv1alpha1.SeverityConfirmed {
		return fmt.Errorf("invalid --severity %q: must be Suspected or Confirmed", *severity)
	}
	if *skipDiag && sev != nhv1alpha1.SeverityConfirmed {
		return errors.New("--skip-diagnostic can only be used with --severity Confirmed")
	}

	ts := strconv.FormatInt(nowFn().Unix(), 36)
	repName := nodehealth.FormatReportName("report", nodeName, ts)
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

// parseInterspersedFlags allows flags to appear before or after positional
// arguments (matching kubectl UX, e.g. `kubectl nodehealth verify node-1 --watch`)
// without pulling in any external CLI parsing dependency.
func parseInterspersedFlags(fs *flag.FlagSet, args []string) error {
	boolFlags := make(map[string]bool)
	fs.VisitAll(func(f *flag.Flag) {
		if bf, ok := f.Value.(interface{ IsBoolFlag() bool }); ok && bf.IsBoolFlag() {
			boolFlags[f.Name] = true
		}
	})

	flagArgs := make([]string, 0, len(args))
	posArgs := make([]string, 0, 2)
	sawDashDash := false
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "--" {
			sawDashDash = true
			posArgs = append(posArgs, args[i+1:]...)
			break
		}
		if !strings.HasPrefix(arg, "-") || arg == "-" {
			posArgs = append(posArgs, arg)
			continue
		}
		flagArgs = append(flagArgs, arg)
		trimmed := strings.TrimLeft(arg, "-")
		name, _, hasEq := strings.Cut(trimmed, "=")
		if hasEq || boolFlags[name] || name == "h" || name == "help" {
			continue
		}
		if i+1 < len(args) {
			i++
			flagArgs = append(flagArgs, args[i])
		}
	}

	if sawDashDash {
		flagArgs = append(flagArgs, "--")
	}
	reordered := append(flagArgs, posArgs...)
	return fs.Parse(reordered)
}

func dashIfEmpty(s string) string {
	if s == "" {
		return "-"
	}
	return s
}
