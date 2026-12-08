// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// The tick's operator log. Every print is an activity in the run's history,
// so a tick prints a header, one batch per phase and a footer: history grows
// with phases, never with nodes
package touchless

import (
	"fmt"
	"maps"
	"slices"
	"strings"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
)

const (
	// printByteCap bounds one print, which history stores as both the
	// activity's input and its result
	printByteCap = 16 * 1024
	// printLineCap keeps one long error from crowding out the rest of a print
	printLineCap    = 1024
	printNamesShown = 5
	// printGroupLines bounds per-group lines: a node-unit phase has one group per node
	printGroupLines = 20
)

// tickLog holds facts four primitives produce so their phase prints once
type tickLog struct {
	phases map[pipeline.PhaseType]*phaseLog
	// failed holds print failures that have no result of their own to land in
	failed []string
}

type phaseLog struct {
	reconciled    *ReconcileResult
	conditions    []NotificationCondition
	executeErrors []string
	refused       []NotificationCondition
}

func (t *TickContext) loggedPhase(phase pipeline.PhaseType) *phaseLog {
	if t.log.phases == nil {
		t.log.phases = map[pipeline.PhaseType]*phaseLog{}
	}
	entry, ok := t.log.phases[phase]
	if !ok {
		entry = &phaseLog{}
		t.log.phases[phase] = entry
	}
	return entry
}

// would words a line for the tick's mode, so a dry tick never reads as done
func (t *TickContext) would(live, dry string) string {
	if t.dryRun {
		return dry
	}
	return live
}

func printTick(ctx workflow.Context, tick *TickContext, lines []string) error {
	return tick.deps.Printer.Print(ctx, capPrint(lines))
}

func capPrint(lines []string) string {
	var out strings.Builder
	for i, line := range lines {
		if len(line) > printLineCap {
			line = strings.ToValidUTF8(line[:printLineCap], "") + " ..."
		}
		if out.Len()+len(line)+1 > printByteCap-128 {
			fmt.Fprintf(&out, "\n... %d more line(s) cut to keep this print under %d bytes", len(lines)-i, printByteCap)
			break
		}
		if i > 0 {
			out.WriteByte('\n')
		}
		out.WriteString(line)
	}
	return out.String()
}

func names(list []string) string {
	sorted := slices.Sorted(slices.Values(list))
	if len(sorted) <= printNamesShown {
		return strings.Join(sorted, ", ")
	}
	return fmt.Sprintf("%s (+%d more)", strings.Join(sorted[:printNamesShown], ", "), len(sorted)-printNamesShown)
}

func capLines(lines []string, what string) []string {
	if len(lines) <= printGroupLines {
		return lines
	}
	return append(slices.Clone(lines[:printGroupLines]), fmt.Sprintf("  ... and %d more %s", len(lines)-printGroupLines, what))
}

func countsLine(counts ...any) string {
	parts := make([]string, 0, len(counts)/2)
	for i := 0; i+1 < len(counts); i += 2 {
		if n := counts[i+1].(int); n > 0 {
			parts = append(parts, fmt.Sprintf("%d %s", n, counts[i]))
		}
	}
	return strings.Join(parts, ", ")
}

func headerLines(tick *TickContext) []string {
	scope := tick.scope.Scope()
	run := fmt.Sprintf("run %d", tick.pipelineRunID)
	if tick.dryRun {
		run = "dry run: nothing is moved, drained, launched, reset, recorded or sent"
	}
	phases := make([]string, 0, len(tick.spec.Phases))
	for _, phase := range tick.spec.Phases {
		phases = append(phases, fmt.Sprintf("%s (role %s)", phase.Name, phase.Role))
	}
	lines := []string{
		fmt.Sprintf("touchless tick for %s/%s, %s", scope.ScriptName, scope.EntrypointName, run),
		"phases: " + strings.Join(phases, " -> "),
		fmt.Sprintf("nodes known from past runs: %d; standing notices: %d", len(tick.participation), len(tick.memo.standing)),
	}
	var overrides []string
	for _, phase := range slices.Sorted(maps.Keys(tick.thresholdOverridesByPhase)) {
		byGroup := tick.thresholdOverridesByPhase[phase]
		for _, group := range slices.Sorted(maps.Keys(byGroup)) {
			overrides = append(overrides, fmt.Sprintf("%s %s min %d", phase, group, byGroup[group].MinNodes))
		}
	}
	if len(overrides) > 0 {
		lines = append(lines, "threshold overrides: "+names(overrides))
	}
	if len(tick.launchTags) > 0 {
		lines = append(lines, "launch tags: "+strings.Join(tick.launchTags, ", "))
	}
	return lines
}

// an idle phase prints one line saying why, so a quiet tick reads at a glance
func phaseLines(tick *TickContext, phase phaseSpec, discovered *DiscoverResult, selected *SelectResult, logged *phaseLog, outcome *PhaseOutcome, conditions []NotificationCondition) []string {
	byHostname := discovered.byHostname()
	unregistered := discovered.unregistered
	cohort := fmt.Sprintf("%d node(s) in role %s", len(discovered.Nodes), phase.Role)
	if counts := countsLine("launchable", len(discovered.Launchable()), "resolving", len(discovered.Resolving()),
		"excluded", len(discovered.NonLaunchable()), "unregistered", len(unregistered)); counts != "" {
		cohort += ": " + counts
	}

	var excluded []string
	byCode := map[pipeline.ReasonCodeType][]string{}
	for _, node := range discovered.Nodes {
		if node.Launchability == NonLaunchable {
			code := exclusionReasonCode(node)
			byCode[code] = append(byCode[code], hostnameWithDetail(node.Hostname, nonLaunchableReason(node)))
		}
	}
	for _, code := range slices.Sorted(maps.Keys(byCode)) {
		label := "excluded"
		if code != pipeline.ReasonCodeNone {
			label += " " + string(code)
		}
		excluded = append(excluded, fmt.Sprintf("  %s (%d): %s", label, len(byCode[code]), names(byCode[code])))
	}
	if len(unregistered) > 0 {
		excluded = append(excluded, fmt.Sprintf("  unregistered (%d): %s", len(unregistered), names(unregistered)))
	}

	var held []string
	// read once for every held line
	type groupCohort struct{ launchable, total int }
	cohorts := map[string]groupCohort{}
	for _, node := range discovered.Nodes {
		cohort := cohorts[node.Group]
		cohort.total++
		if node.Launchability == Launchable {
			cohort.launchable++
		}
		cohorts[node.Group] = cohort
	}
	withheld := slices.Clone(selected.Withheld)
	slices.SortFunc(withheld, func(a, b GroupReadiness) int { return strings.Compare(a.Group, b.Group) })
	for _, group := range withheld {
		cohort := cohorts[group.Group]
		held = append(held, heldLine(phase, group, cohort.launchable, cohort.total, byHostname, selected))
	}

	var reconciled []string
	if logged.reconciled != nil {
		for _, action := range logged.reconciled.Actions {
			hosts := names(hostnamesOf(action.Nodes))
			switch action.Kind {
			case ActionMove:
				reconciled = append(reconciled, fmt.Sprintf("  %s %d to role %s: %s (%s)", tick.would("moved", "would move"), len(action.Nodes), action.ToRole, hosts, action.Reason))
			case ActionResume:
				reconciled = append(reconciled, fmt.Sprintf("  %s %d: %s", tick.would("lifted the drain on", "would lift the drain on"), len(action.Nodes), hosts))
			case ActionQuiesce:
				reconciled = append(reconciled, fmt.Sprintf("  %s %d: %s (%s)", tick.would("drained", "would drain"), len(action.Nodes), hosts, action.Reason))
			}
		}
		if len(logged.reconciled.Held) > 0 {
			reconciled = append(reconciled, fmt.Sprintf("  misplaced but left in place (%d): %s", len(logged.reconciled.Held), names(logged.reconciled.Held)))
		}
	}

	launches := tick.would("launched", "would launch")
	launchActions := outcome.Actions
	if !tick.dryRun {
		launchActions = nil
		for _, execution := range outcome.Executions {
			launchActions = append(launchActions, execution.Performed...)
		}
	}
	resetVerb := tick.would("reset", "would reset")
	var launched, resets []string
	for _, action := range launchActions {
		switch action.Kind {
		case ActionLaunch:
			launched = append(launched, fmt.Sprintf("  %s %s on %s: %d node(s)", launches, action.TestWorkflowName, action.Group, len(action.Nodes)))
		case ActionResetPhaseTest:
			// the reset is why the unit's earlier passes stop counting
			resets = append(resets, resetLine(resetVerb, action))
		}
	}

	// a pass the delta rule already recorded is old news, not a graduation this tick
	acted := map[string]bool{}
	for _, action := range outcome.Actions {
		for _, node := range action.Nodes {
			acted[node.Hostname] = true
		}
	}
	var graduated []string
	for _, hostname := range outcome.Graduated {
		if acted[hostname] {
			graduated = append(graduated, hostname)
		}
	}
	var moved []string
	if len(graduated) > 0 {
		edge := fmt.Sprintf("on to %s", phase.OnPassTo)
		if phase.Terminal() {
			edge = "to role " + phase.OnPassToGraduationRole
		}
		moved = append(moved, fmt.Sprintf("  %s %d %s: %s", tick.would("graduated", "would graduate"), len(graduated), edge, names(graduated)))
	}
	for _, decision := range outcome.FitnessDecisions {
		moved = append(moved, fmt.Sprintf("  decided fitness of domain %s: %s (record %s)", decision.Domain, decision.Verdict, decision.RecordID))
	}
	routedByRole := map[string][]string{}
	for _, hostname := range slices.Sorted(maps.Keys(outcome.RoutedOut)) {
		routedByRole[outcome.RoutedOut[hostname]] = append(routedByRole[outcome.RoutedOut[hostname]], hostname)
	}
	for _, role := range slices.Sorted(maps.Keys(routedByRole)) {
		moved = append(moved, fmt.Sprintf("  %s %d to role %s: %s", tick.would("routed", "would route"), len(routedByRole[role]), role, names(routedByRole[role])))
	}

	var failed []string
	for _, execution := range outcome.Executions {
		if execution.Failed != nil {
			failed = append(failed, fmt.Sprintf("  %s failed: %s", execution.Batch, execution.Failed.Cause))
		}
	}
	if logged.reconciled != nil {
		for _, err := range logged.reconciled.Errors {
			failed = append(failed, "  reconcile error: "+err)
		}
	}
	for _, err := range outcome.Errors {
		failed = append(failed, "  execute error: "+err)
	}

	var notices []string
	for _, condition := range conditions {
		label := string(condition.Kind)
		if condition.Group != "" {
			label += " " + condition.Group
		}
		switch condition.action {
		case actionRaise:
			notices = append(notices, fmt.Sprintf("  %s %s: %s", tick.would("raises", "would raise"), label, names(condition.Hostnames)))
		case actionClear:
			notices = append(notices, fmt.Sprintf("  %s %s", tick.would("clears", "would clear"), label))
		}
	}

	passedEarlier := len(outcome.Passed) - len(graduated)
	if len(held)+len(reconciled)+len(launched)+len(resets)+len(moved)+len(failed) == 0 && !raisesAny(conditions) {
		why := "no nodes in role " + phase.Role
		if len(discovered.Nodes) > 0 {
			why = "nothing due; " + cohort
			if counts := countsLine("passed earlier", passedEarlier, "running", len(outcome.Running),
				"failed", len(outcome.Failed), "canceled", len(outcome.Canceled)); counts != "" {
				why += "; tests: " + counts
			}
		}
		return []string{fmt.Sprintf("%s: nothing to do: %s", phase.Name, why)}
	}

	lines := []string{fmt.Sprintf("%s: %s", phase.Name, cohort)}
	lines = append(lines, excluded...)
	if total := len(selected.Ready) + len(selected.Withheld); total > 0 {
		lines = append(lines, fmt.Sprintf("  groups: %d ready, %d held", len(selected.Ready), len(selected.Withheld)))
	}
	lines = append(lines, capLines(held, "held groups")...)
	lines = append(lines, reconciled...)
	lines = append(lines, capLines(resets, "resets")...)
	lines = append(lines, capLines(launched, "launches")...)
	lines = append(lines, moved...)
	if counts := countsLine("passed", len(outcome.Passed), "running", len(outcome.Running),
		"failed", len(outcome.Failed), "canceled", len(outcome.Canceled)); counts != "" {
		lines = append(lines, "  tests: "+counts)
	}
	lines = append(lines, capLines(failed, "errors")...)
	lines = append(lines, capLines(notices, "notices")...)
	return lines
}

// a unit has no name only when its nodes' topology labels are missing or
// disagree, so the line says so rather than guess one
func resetLine(verb string, action PlannedAction) string {
	label, ok := resetUnitLabel(action)
	if !ok {
		label = "an unnamed " + string(action.Unit)
	}
	return fmt.Sprintf("  %s %s for %s: %d node(s), earlier results cleared", verb, action.ResetTest.WorkflowName, label, len(action.Nodes))
}

// resetUnitLabel names the unit a reset reruns, so an operator reads which
// node, rack or domain it hit
func resetUnitLabel(action PlannedAction) (string, bool) {
	switch {
	case action.Unit == groupingUnitNode && len(action.Nodes) == 1:
		return "node " + action.Nodes[0].Hostname, true
	case action.Unit == groupingUnitRack && action.RackName != "":
		return "rack " + action.RackName, true
	case action.Unit == groupingUnitDomain && action.DomainName != "":
		return "domain " + action.DomainName, true
	}
	return "", false
}

func raisesAny(conditions []NotificationCondition) bool {
	return slices.ContainsFunc(conditions, func(condition NotificationCondition) bool { return condition.action == actionRaise })
}

func heldLine(phase phaseSpec, group GroupReadiness, launchable, total int, byHostname map[string]NodeClassification, selected *SelectResult) string {
	quorum := fmt.Sprintf("quorum %d", group.EffectiveQuorum)
	if _, overridden := selected.thresholdOverridesByGroup[group.Group]; overridden {
		quorum += " (override)"
	}
	blockers := group.Summary
	if len(group.HoldReasons) > 0 {
		hosts := slices.Sorted(maps.Keys(group.HoldReasons))
		described := make([]string, 0, printNamesShown)
		for _, hostname := range hosts[:min(len(hosts), printNamesShown)] {
			state := "not in this role"
			if classification, found := byHostname[hostname]; found {
				state = strings.ToLower(string(classification.Launchability))
			}
			described = append(described, fmt.Sprintf("%s [%s] %s", hostname, state, group.HoldReasons[hostname]))
		}
		blockers = strings.Join(described, "; ")
		if len(hosts) > printNamesShown {
			blockers += fmt.Sprintf("; +%d more", len(hosts)-printNamesShown)
		}
	}
	return fmt.Sprintf("  %s held at %s: %d/%d launchable, %s; %s", group.Group, phase.Name, launchable, total, quorum, blockers)
}

func footerLines(tick *TickContext, settled []NotificationCondition, settleErr error, flushErrors []string) []string {
	lines := []string{fmt.Sprintf("touchless tick done, run %d", tick.pipelineRunID)}
	if tick.dryRun {
		lines = []string{"touchless dry run done: nothing was written or sent"}
	}
	var raised, cleared []string
	for _, condition := range settled {
		if condition.Clearing() {
			cleared = append(cleared, fmt.Sprintf("  %s %s", tick.would("cleared", "would clear"), condition.key()))
			continue
		}
		raised = append(raised, fmt.Sprintf("  %s %s: %s", tick.would("raised", "would raise"), condition.key(), names(condition.Hostnames)))
	}
	if settleErr != nil {
		lines = append(lines, fmt.Sprintf("  notice preview failed: %v", settleErr))
	} else if len(raised)+len(cleared) == 0 {
		lines = append(lines, "  "+tick.would("no notices raised or cleared", "no notices would be raised or cleared"))
	}
	lines = append(lines, capLines(raised, "raised notices")...)
	lines = append(lines, capLines(cleared, "cleared notices")...)
	var errs, refused []string
	for _, phase := range tick.spec.Phases {
		logged := tick.log.phases[phase.Name]
		if logged == nil {
			continue
		}
		for _, condition := range logged.refused {
			refused = append(refused, fmt.Sprintf("    %s %s: %s (%s)", phase.Name, condition.Group, names(condition.Hostnames), condition.Reason))
		}
		if logged.reconciled != nil {
			for _, err := range logged.reconciled.Errors {
				errs = append(errs, fmt.Sprintf("    %s reconcile: %s", phase.Name, err))
			}
		}
		for _, err := range logged.executeErrors {
			errs = append(errs, fmt.Sprintf("    %s execute: %s", phase.Name, err))
		}
	}
	for _, err := range flushErrors {
		errs = append(errs, "    flush: "+err)
	}
	if len(refused) > 0 {
		lines = append(lines, fmt.Sprintf("  launches refused (%d):", len(refused)))
		lines = append(lines, capLines(refused, "refusals")...)
	}
	if len(errs) > 0 {
		lines = append(lines, fmt.Sprintf("  errors (%d):", len(errs)))
		lines = append(lines, capLines(errs, "errors")...)
	}
	return lines
}

// printPhase prints the phase's one batch. A failed print joins the
// outcome's errors only after every decision is made, and never the tick's
// failures, so the verdict and its metrics stay as judged
func (t *tickRun) printPhase(ctx workflow.Context, discovered *DiscoverResult, selected *SelectResult) {
	logged := t.tick.loggedPhase(t.phase.Name)
	conditions := append(slices.Clone(logged.conditions), t.conditions...)
	lines := phaseLines(t.tick, t.phase, discovered, selected, logged, t.outcome, conditions)
	if err := printTick(ctx, t.tick, lines); err != nil {
		t.outcome.Errors = append(t.outcome.Errors, fmt.Sprintf("print phase %s: %v", t.phase.Name, err))
	}
	logged.executeErrors = slices.Clone(t.outcome.Errors)
	// a refusal is no error and its notice is never sent, so only this
	// keeps it in the footer
	logged.refused = nil
	for _, condition := range t.conditions {
		if condition.Kind == conditionLaunchRefused {
			logged.refused = append(logged.refused, condition)
		}
	}
}
