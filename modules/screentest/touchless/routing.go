// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Result routing: what happens to a node whose evidence is settled. Pure
// planners: spec and snapshot in, actions out
package touchless

import (
	"fmt"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
)

// planExcludedSettlement plans one gate-excluded member's disposition: the
// gate already pulled it from its group's cohort, but its evidence still
// tells its own story. Total over the dispositions and fail-closed, so a new
// class cannot silently go unhandled here either
func planExcludedSettlement(phase phaseSpec, snapshot nodePhaseSnapshot, settlement string, route failureRoute) (routedPlan, error) {
	switch decided := snapshot.Disposition; decided {
	case dispositionSettledPass:
		shape := recordShape{
			pipeline.NodeTransitionPhasePassed, pipeline.PhaseStatusPassed,
			fmt.Sprintf("passed %s; graduation held: node is not launchable, awaiting review", phase.Name),
		}
		record := passRecordAction(phase, snapshot.NodeRef, shape.transition, shape.status, shape.reason)
		return routedPlan{actions: []PlannedAction{record}}, nil
	case dispositionSettledExhausted, dispositionRetestFailed:
		return routeResult(phase, snapshot, settlement, route, false)
	case dispositionSkipCanceled:
		// the same park record a counted member's own launch planning writes:
		// exclusion changes who plans it, never whether it lands
		return routedPlan{actions: []PlannedAction{canceledParkRecord(phase, snapshot.NodeRef)}}, nil
	case dispositionWaitRunning, dispositionFirstLaunch, dispositionRelaunch:
		// the gate already excluded the node; anything unsettled waits
		return routedPlan{}, nil
	case dispositionSettledCredited:
		// settled here too, excluded or not: no record, no route — the
		// owed phase carries the node forward once it launches
		return routedPlan{}, nil
	case dispositionRetestPending:
		// the unit's rerun supersedes this verdict; routing it again would
		// send the returnee back on evidence the reset disowns
		return routedPlan{}, nil
	default:
		return routedPlan{}, fmt.Errorf("node %s got unmapped disposition %q; refusing to route an unhandled class", snapshot.Hostname, decided)
	}
}

// routedPlan is one node's settled result, routed once: the actions to
// perform, so a caller never re-derives them by scanning actions
type routedPlan struct {
	actions            []PlannedAction
	graduationDeferred bool
	routedTo           string
}

// routeResult decides what happens to one node whose result is settled: a
// pass, or spec-declared failure routing. A pass defers graduation while its
// group still owes resolution: a domain reset reruns the group's cohort
// intact, and a pass that already graduated out could not rejoin it
func routeResult(phase phaseSpec, snapshot nodePhaseSnapshot, settlement string, route failureRoute, groupOwesResolution bool) (routedPlan, error) {
	if snapshot.DatacenterNodeID == "" {
		return routedPlan{}, fmt.Errorf("node %s has no datacenter node id; refusing a producer bug", snapshot.Hostname)
	}
	node := snapshot.NodeRef
	var plan []PlannedAction
	var shape recordShape
	var err error
	switch latest := snapshot.LatestEvent; {
	case latest == EventPassed:
		if !phase.Terminal() {
			switch phase.OnPassMechanism {
			case passMechanismHistory:
				// nothing to verify: the next phase runs in the same role and
				// picks the node up from its recorded pass
			case passMechanismMove:
				if phase.NextPhaseRole == "" {
					return routedPlan{}, fmt.Errorf("phase %q has no resolved next-phase role; resolveNextPhaseRoles must run before routing", phase.Name)
				}
			case "":
				return routedPlan{}, fmt.Errorf("phase %q declares an on_pass edge but no pass mechanism; declare via: history or via: move", phase.Name)
			default:
				return routedPlan{}, fmt.Errorf("phase %q declares unknown pass mechanism %q", phase.Name, phase.OnPassMechanism)
			}
		}
		shape = recordShape{pipeline.NodeTransitionPhasePassed, pipeline.PhaseStatusPassed, "passed " + string(phase.Name)}
		// movement defers, the verdict does not: the pass row plants the tick it
		// settles, byte-identical to graduation's own mint, so the late-verdict
		// rule lands it once and graduation later restates it into silence
		if groupOwesResolution {
			return routedPlan{
				actions:            []PlannedAction{passRecordAction(phase, node, shape.transition, shape.status, shape.reason)},
				graduationDeferred: true,
			}, nil
		}
		// the switch is the emission site: it states which transition, status,
		// and reason this event graduates with, so a future graduating event
		// states its own
		plan, err = graduationActions(phase, node, shape.transition, shape.status, shape.reason)
	case blockingTerminalEvents[latest]:
		shape, err = exhaustedFailureShape(phase, snapshot)
		if err != nil {
			return routedPlan{}, err
		}
		plan, err = failureActions(phase, node, shape, settlement, route)
	default:
		return routedPlan{}, fmt.Errorf("node %s reached terminal routing with non-terminal event %q", snapshot.Hostname, latest)
	}
	if err != nil {
		return routedPlan{}, err
	}
	routedTo := moveDestination(plan)
	return routedPlan{actions: plan, routedTo: routedTo}, nil
}

// moveDestination reads a plan's move, if it has one — the role a routed
// node is headed to
func moveDestination(plan []PlannedAction) string {
	for _, action := range plan {
		if action.Kind == ActionMove {
			return action.ToRole
		}
	}
	return ""
}

// recordShape is one settlement record's stated fields, returned whole so
// every emission site states the same story byte-for-byte
type recordShape struct {
	transition pipeline.NodeTransitionType
	status     pipeline.PhaseStatusType
	reason     string
}

// exhaustedFailureShape names the record class an exhausted settlement writes.
// Single-sourced for routing and for reconcile's exhausted-stray observation:
// the two emit the same story from different seats, and the delta rule can
// only collapse them into one row if every field is byte-identical — both
// seats fold the same statuses read, so the breakdown's counts agree too
func exhaustedFailureShape(phase phaseSpec, snapshot nodePhaseSnapshot) (recordShape, error) {
	breakdown := exhaustionBreakdown(snapshot, phase.MaxTestRuns)
	switch latest := snapshot.LatestEvent; latest {
	case EventFailed:
		return recordShape{
			pipeline.NodeTransitionPhaseFailed, pipeline.PhaseStatusFailed,
			failedReason(phase) + "; exhausted: " + breakdown,
		}, nil
	case EventUnknown, EventSkipped:
		// deliberately FAILED, not SKIPPED: in the projection SKIPPED means
		// the pipeline chose not to run the phase, and exhausted evidence
		// without a verdict is not that choice — the reason carries the
		// distinction, and names which no-verdict class the evidence settled as
		return recordShape{
			pipeline.NodeTransitionPhaseFailed, pipeline.PhaseStatusFailed,
			fmt.Sprintf("exhausted %s attempts without a verdict (last run %s): %s", phase.Name, latest, breakdown),
		}, nil
	default:
		return recordShape{}, fmt.Errorf("event %q is not an exhausted settlement; refusing a producer bug", latest)
	}
}

// exhaustionBreakdown states the settled evidence's arithmetic — how many of
// the counted runs failed, against the cap that settled them — so the failure
// record answers "how did the attempts go" without a run-history dig
func exhaustionBreakdown(snapshot nodePhaseSnapshot, maxTestRuns int) string {
	failedRuns := snapshot.RunsByEvent[EventFailed]
	failures := fmt.Sprintf("%d failures", failedRuns)
	if failedRuns == 1 {
		failures = "1 failure"
	}
	runs := fmt.Sprintf("%d runs", snapshot.NumberOfRuns)
	if snapshot.NumberOfRuns == 1 {
		runs = "1 run"
	}
	return fmt.Sprintf("%s in %s (cap %d)", failures, runs, maxTestRuns)
}

// passRecordAction is the one constructor every record a settled pass
// writes uses, so each carries the same next_step
func passRecordAction(phase phaseSpec, node NodeRef, transition pipeline.NodeTransitionType, status pipeline.PhaseStatusType, reason string) PlannedAction {
	record := newRecordAction(phase.Name, []NodeRef{node}, transition, status, pipeline.ReasonCodeNone, reason)
	record.NextPhase = phase.OnPassTo
	if phase.Terminal() {
		record.NextPhase = pipeline.PhaseNone
	}
	return record
}

func graduationActions(phase phaseSpec, node NodeRef, transition pipeline.NodeTransitionType, status pipeline.PhaseStatusType, reason string) ([]PlannedAction, error) {
	nodes := []NodeRef{node}

	// every pass is recorded, terminal or not: the log and the node-state
	// projection must tell the node's story even when nothing moves
	passRecord := passRecordAction(phase, node, transition, status, reason)

	if phase.Terminal() {
		// the exit transition derives from the exit's kind (terminal); the
		// status restates the graduating evidence
		completionRecord := newRecordAction(phase.Name, nodes, pipeline.NodeTransitionMovedToHealthy, status, pipeline.ReasonCodeNone, "completed the pipeline at "+string(phase.Name))
		completionRecord.ToRole = phase.OnPassToGraduationRole
		// a terminal to_role naming the phase's own role means "finish in
		// place": the completion is recorded, nothing physically moves
		if phase.OnPassToGraduationRole == phase.Role {
			return []PlannedAction{passRecord, completionRecord}, nil
		}
		return []PlannedAction{
			passRecord,
			newMoveAction(phase.Name, nodes, phase.destinationRoleOnPass(), "completed the pipeline at "+string(phase.Name)),
			completionRecord,
		}, nil
	}

	// the runtime executes what the spec declared rather than deriving it, so
	// the two can never quietly diverge; the switch fails closed like every
	// vocabulary switch, even though routeResult already validated the edge
	switch phase.OnPassMechanism {
	case passMechanismMove:
		return []PlannedAction{
			passRecord,
			newMoveAction(phase.Name, nodes, phase.destinationRoleOnPass(), "advancing to "+string(phase.OnPassTo)),
			// the transition derives from the edge's kind (an advance); the
			// status restates the graduating evidence. next_step must restate
			// the pass record's own so this later write does not clobber it
			passRecordAction(phase, node, pipeline.NodeTransitionMovedToNextPhaseReservation, status, "advancing to "+string(phase.OnPassTo)),
		}, nil
	case passMechanismHistory:
		return []PlannedAction{passRecord}, nil
	default:
		return nil, fmt.Errorf("phase %q graduates by unknown mechanism %q; refusing a producer bug", phase.Name, phase.OnPassMechanism)
	}
}

// failureRoute is one phase's resolved on_fail destination: the role name,
// its record, and whether the spec routes at all — resolved once so no
// consumer re-derives routedness from the phase
type failureRoute struct {
	toRole      string
	destination role
	onReturn    returnPolicy
	routed      bool
	// held says the member is under repair: the route is recorded with its
	// outcome but plans nothing, so no path can move it or park it mid-repair
	held bool
}

// awaitsReturn says the route lands where its nodes come back from
func (r failureRoute) awaitsReturn() bool {
	return r.routed && r.destination.class == roleClassAwaitedFailure
}

// retestsOnReturn says a returned node reruns its unit's phase
func (r failureRoute) retestsOnReturn() bool {
	return r.awaitsReturn() && r.onReturn == returnRetestPhase
}

// failureRouteRole resolves the on_fail destination's role record
func failureRouteRole(spec *pipelineSpec, phase phaseSpec) (failureRoute, error) {
	edge, routed := phase.nodeFailEdge()
	if !routed {
		return failureRoute{}, nil
	}
	destination, err := spec.roleFor(edge.ToRole)
	if err != nil {
		return failureRoute{}, err
	}
	return failureRoute{toRole: edge.ToRole, destination: destination, onReturn: edge.OnReturn, routed: true}, nil
}

func failureActions(phase phaseSpec, node NodeRef, shape recordShape, settlement string, route failureRoute) ([]PlannedAction, error) {
	nodes := []NodeRef{node}
	if route.held {
		return nil, nil
	}
	if !route.routed {
		// unrouted: parked at this phase; reconcile writes the same row
		// independently, and the two collapse into one only if byte-identical
		return []PlannedAction{parkRecord(phase, nodes, shape)}, nil
	}

	// the failure record stays byte-stable per standing situation (the store
	// and delta rule collapse re-observation; its exhaustion breakdown moves
	// only with the runs); the test settlement rides only the records
	// below that fire once per settlement
	failureRecord := newRecordAction(phase.Name, nodes, shape.transition, shape.status, pipeline.ReasonCodeNone, shape.reason)

	detailed := func(text string) string {
		if settlement == "" {
			return text
		}
		return text + " (" + settlement + ")"
	}

	// the transition records the handoff's meaning, derived from the
	// destination's class: an awaited destination hands the node to
	// remediation, an unhealthy one parts with it. The switch fails closed:
	// load validation forbids testing roles and graduation targets here, and
	// the derivation classes every failure destination as one of the two
	var routedTransition pipeline.NodeTransitionType
	switch route.destination.class {
	case roleClassUnhealthyFailure:
		routedTransition = pipeline.NodeTransitionRoutedToUnhealthy
	case roleClassAwaitedFailure:
		routedTransition = pipeline.NodeTransitionRoutedToBreakfix
	default:
		return nil, fmt.Errorf("failure destination %q resolved as class %q; refusing a producer bug", route.toRole, route.destination.class)
	}

	// the receipt's status restates the evidence that routed the node
	receipt := newRecordAction(phase.Name, nodes, routedTransition, shape.status, pipeline.ReasonCodeNone, detailed("routed to "+route.toRole))
	receipt.ToRole = route.toRole
	return []PlannedAction{
		failureRecord,
		newMoveAction(phase.Name, nodes, route.toRole, shape.reason),
		receipt,
	}, nil
}

// failedReason is single-sourced as the shared base of the under-cap record
// and the at-cap record: the two never mint for the same node on the same
// tick (a node is under the cap or at it), and the at-cap reason adds only
// the exhaustion breakdown — new information the delta rule should land as a
// new row exactly once
func failedReason(phase phaseSpec) string {
	return "failed " + string(phase.Name)
}

// underCapFailureRecord returns the PHASE_FAILED record for a failure with
// attempts left: failure history is written as it happens, not only at
// exhaustion. Re-emitting an identical record is safe within a tick (the
// store dedups it); across ticks the engine's delta rule keeps a parked
// failure from re-recording every tick. Incomplete classes write nothing
// until they settle
func underCapFailureRecord(phase phaseSpec, snapshot nodePhaseSnapshot, transition pipeline.NodeTransitionType, status pipeline.PhaseStatusType) ([]PlannedAction, error) {
	if snapshot.LatestEvent != EventFailed {
		return nil, nil
	}
	if snapshot.DatacenterNodeID == "" {
		return nil, fmt.Errorf("node %s has no datacenter node id; refusing a producer bug", snapshot.Hostname)
	}
	return []PlannedAction{newRecordAction(phase.Name, []NodeRef{snapshot.NodeRef}, transition, status, pipeline.ReasonCodeNone, failedReason(phase))}, nil
}
