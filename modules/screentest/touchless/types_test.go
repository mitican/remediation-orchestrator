// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Tests for the plan vocabulary's own rules: effect coalescing and the
// group-campaign fold
package touchless

import (
	"fmt"
	"strings"
	"testing"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
)

// a hundred routed nodes must cost one platform call: same-shaped effects
// merge within a group's batch, first occurrence surviving the merge

func TestCoalesceEffects(t *testing.T) {
	node := func(hostname string) []NodeRef {
		return []NodeRef{{Hostname: hostname, DatacenterNodeID: "d-" + hostname}}
	}
	record := newRecordAction("SNST", node("n2"), pipeline.NodeTransitionPhaseFailed, pipeline.PhaseStatusFailed, pipeline.ReasonCodeNone, "failed")
	merged := coalesceEffects([]PlannedAction{
		newMoveAction("SNST", node("n1"), "breakfix", "failed SNST"),
		record,
		newMoveAction("SNST", node("n2"), "breakfix", "failed SNST"),
		newMoveAction("SNST", node("n3"), "healthy", "passed SNST"),
	})
	if len(merged) != 3 {
		t.Fatalf("merged = %+v, want the two same-shaped moves folded into one", merged)
	}
	if merged[0].Kind != ActionMove || len(merged[0].Nodes) != 2 || merged[0].Nodes[1].Hostname != "n2" {
		t.Errorf("first action = %+v, want the breakfix move holding n1 and n2 at its original seat", merged[0])
	}
	if merged[1].Kind != ActionRecord || merged[2].ToRole != "healthy" {
		t.Errorf("merged = %+v, want the record and the different-role move untouched", merged)
	}
}

// identical records land as one write, whatever their node count
func TestCoalesceEffectsMergesIdenticalRecords(t *testing.T) {
	node := func(hostname string) []NodeRef {
		return []NodeRef{{Hostname: hostname, DatacenterNodeID: "d-" + hostname}}
	}
	a := newRecordAction("SNST", node("n1"), pipeline.NodeTransitionPhasePassed, pipeline.PhaseStatusPassed, pipeline.ReasonCodeNone, "passed SNST")
	b := newRecordAction("SNST", node("n2"), pipeline.NodeTransitionPhasePassed, pipeline.PhaseStatusPassed, pipeline.ReasonCodeNone, "passed SNST")
	merged := coalesceEffects([]PlannedAction{a, b})
	if len(merged) != 1 || len(merged[0].Nodes) != 2 {
		t.Fatalf("merged = %+v, want both nodes' identical records folded into one", merged)
	}
}

// a difference in any one signature field must keep two records separate
func TestCoalesceEffectsKeepsDifferingRecordsSeparate(t *testing.T) {
	base := func() PlannedAction {
		return newRecordAction("SNST", []NodeRef{{Hostname: "n1", DatacenterNodeID: "d-n1"}},
			pipeline.NodeTransitionPhasePassed, pipeline.PhaseStatusPassed, pipeline.ReasonCodeNone, "passed SNST")
	}
	tests := []struct {
		name string
		vary func(PlannedAction) PlannedAction
	}{
		{"phase", func(a PlannedAction) PlannedAction { a.Phase = "MNST"; return a }},
		{"transition type", func(a PlannedAction) PlannedAction { a.TransitionType = pipeline.NodeTransitionPhaseFailed; return a }},
		{"phase status", func(a PlannedAction) PlannedAction { a.PhaseStatus = pipeline.PhaseStatusFailed; return a }},
		{"reason code", func(a PlannedAction) PlannedAction { a.ReasonCode = pipeline.ReasonCodeType("OPERATOR"); return a }},
		{"reason", func(a PlannedAction) PlannedAction { a.Reason = "a different reason"; return a }},
		{"next phase", func(a PlannedAction) PlannedAction { a.NextPhase = "MRST"; return a }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			a := base()
			b := tt.vary(base())
			b.Nodes = []NodeRef{{Hostname: "n2", DatacenterNodeID: "d-n2"}}
			merged := coalesceEffects([]PlannedAction{a, b})
			if len(merged) != 2 {
				t.Errorf("merged = %+v, want the %s difference to keep them separate", merged, tt.name)
			}
		})
	}
}

// the order guard: A:X, B:Y, B:X — B:X must not fold into A:X ahead of B's
// own earlier Y, which would invert B's write order
func TestCoalesceEffectsOrderGuardKeepsPerNodeOrder(t *testing.T) {
	nodeA := []NodeRef{{Hostname: "a", DatacenterNodeID: "d-a"}}
	nodeB := []NodeRef{{Hostname: "b", DatacenterNodeID: "d-b"}}
	recordX := func(nodes []NodeRef) PlannedAction {
		return newRecordAction("SNST", nodes, pipeline.NodeTransitionPhasePassed, pipeline.PhaseStatusPassed, pipeline.ReasonCodeNone, "X")
	}
	recordY := func(nodes []NodeRef) PlannedAction {
		return newRecordAction("SNST", nodes, pipeline.NodeTransitionPhaseFailed, pipeline.PhaseStatusFailed, pipeline.ReasonCodeNone, "Y")
	}
	merged := coalesceEffects([]PlannedAction{recordX(nodeA), recordY(nodeB), recordX(nodeB)})
	if len(merged) != 3 {
		t.Fatalf("merged = %+v, want 3 actions: the guard must refuse B:X joining A:X's seat", merged)
	}
	if merged[0].Reason != "X" || len(merged[0].Nodes) != 1 || merged[0].Nodes[0].Hostname != "a" {
		t.Errorf("seat 0 = %+v, want A's X alone", merged[0])
	}
	if merged[1].Reason != "Y" || merged[1].Nodes[0].Hostname != "b" {
		t.Errorf("seat 1 = %+v, want B's Y", merged[1])
	}
	if merged[2].Reason != "X" || merged[2].Nodes[0].Hostname != "b" {
		t.Errorf("seat 2 = %+v, want B's X, written after B's Y", merged[2])
	}
}

// insufficient_nodes' action names every lever that actually closes the
// shortfall: a threshold override only helps once the missing members are
// gone, never as a standalone fix beside a held or excluded node
func TestInsufficientNodesActionNamesEveryLever(t *testing.T) {
	action := conditionDispositions[conditionInsufficientNodes].action
	for _, want := range []string{"held or excluded", "take them out of the pipeline", "threshold override only helps"} {
		if !strings.Contains(action, want) {
			t.Errorf("action = %q, want it to say %q", action, want)
		}
	}
}

// vocabulary tripwire, plan side: every action kind must have a constructor
// that validatePlan accepts, so a new kind cannot land without a well-formed
// shape wired in

func TestActionKindVocabularyIsCanonical(t *testing.T) {
	node := []NodeRef{{Hostname: "n1", DatacenterNodeID: "d-n1"}}
	for _, kind := range allActionKinds {
		var action PlannedAction
		switch kind {
		case ActionRecord:
			action = newRecordAction("SNST", node, pipeline.NodeTransitionPhaseFailed, pipeline.PhaseStatusFailed, pipeline.ReasonCodeNone, "failed")
		case ActionMove:
			action = newMoveAction("SNST", node, "breakfix", "failed SNST")
		case ActionResume:
			action = newResumeAction("SNST", node, "resumed")
		case ActionLaunch:
			action = newLaunchAction("SNST", groupingUnitNode, node, "script", "workflow", "group", 1, 0, nil, nil, nil)
		case ActionQuiesce:
			action = PlannedAction{Kind: ActionQuiesce, Nodes: node, Phase: "SNST", Reason: "quiesced"}
		case ActionResetPhaseTest:
			action = newResetPhaseTestAction("SNST", groupingUnitDomain, node, suite{ScriptName: "script", WorkflowName: "workflow"})
		default:
			t.Fatalf("kind %s has no constructor wired into the tripwire", kind)
		}
		if err := validatePlan([]PlannedAction{action}); err != nil {
			t.Errorf("class %s: validatePlan refused a minimal well-formed action: %v", kind, err)
		}
	}
}

// the reset names the unit's domain, and its rack only for a unit finer than a
// domain, even over a single rack
func TestNewResetPhaseTestActionNamesTheUnit(t *testing.T) {
	r1 := []NodeRef{
		{DatacenterNodeID: "d-n1", Hostname: "n1", Domain: "dom1", Rack: "r1"},
		{DatacenterNodeID: "d-n2", Hostname: "n2", Domain: "dom1", Rack: "r1"},
	}
	r1r2 := []NodeRef{r1[0], {DatacenterNodeID: "d-n2", Hostname: "n2", Domain: "dom1", Rack: "r2"}}
	cases := map[string]struct {
		unit   groupingUnit
		nodes  []NodeRef
		rack   string
		domain string
	}{
		"a rack": {groupingUnitRack, r1, "r1", "dom1"},
		"a domain over one rack stays domain-wide": {groupingUnitDomain, r1, "", "dom1"},
		"a node carries its rack":                  {groupingUnitNode, r1, "r1", "dom1"},
		"a domain over two racks":                  {groupingUnitDomain, r1r2, "", "dom1"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			action := newResetPhaseTestAction(pipeline.PhaseSNST, tc.unit, tc.nodes, suite{ScriptName: "st", WorkflowName: "snst"})
			if action.DomainName != tc.domain || action.RackName != tc.rack {
				t.Errorf("action = domain %q rack %q, want domain %q rack %q", action.DomainName, action.RackName, tc.domain, tc.rack)
			}
		})
	}
}

// a duplicate kind would slip past every check that ranges allConditionKinds
func TestConditionKindVocabularyIsClassified(t *testing.T) {
	seen := map[notificationConditionKind]bool{}
	for _, kind := range allConditionKinds {
		if seen[kind] {
			t.Errorf("kind %s listed twice in allConditionKinds", kind)
		}
		seen[kind] = true
	}
}

// groupOwesResolution agrees with the walk: a superseded exhaustion keeps
// the group's campaign open no more than a pass would
func TestGroupOwesResolutionSkipsSupersededExhaustion(t *testing.T) {
	snapshots := []nodePhaseSnapshot{
		{NodeRef: NodeRef{Hostname: "n1", DatacenterNodeID: "d1"}, LatestEvent: EventFailed, NumberOfRuns: 3, Disposition: dispositionSettledExhausted},
		{NodeRef: NodeRef{Hostname: "n2", DatacenterNodeID: "d2"}, LatestEvent: EventPassed, NumberOfRuns: 1, Disposition: dispositionSettledPass},
	}
	// an unrouted exhaustion would hold the campaign open
	owes, err := groupOwesResolution(snapshots, evidenceVerdicts(t, phaseSpec{Name: "SNST"}, failureRoute{}, snapshots, map[string]bool{"n1": true}))
	if err != nil {
		t.Fatalf("groupOwesResolution: %v", err)
	}
	if owes {
		t.Errorf("owes = true, want the superseded exhaustion to close the campaign")
	}
	owes, err = groupOwesResolution(snapshots, evidenceVerdicts(t, phaseSpec{Name: "SNST"}, failureRoute{}, snapshots, nil))
	if err != nil {
		t.Fatalf("groupOwesResolution: %v", err)
	}
	if !owes {
		t.Errorf("owes = false, want the unsuperseded exhaustion to keep the campaign open")
	}
}

// a cohort-sized plan merges into one action per shape, in the order the plan
// named the nodes, and the merge never grows the caller's slices
func TestCoalesceEffectsMergesAtCohortScale(t *testing.T) {
	const nodes = 5000
	plan := make([]PlannedAction, 0, 2*nodes)
	for i := range nodes {
		// spare capacity would let an in-place append corrupt the caller's slice
		ref := make([]NodeRef, 1, 4)
		ref[0] = NodeRef{Hostname: fmt.Sprintf("n%05d", i), DatacenterNodeID: fmt.Sprintf("d-n%05d", i)}
		plan = append(plan,
			newRecordAction("SNST", ref, pipeline.NodeTransitionPhasePassed, pipeline.PhaseStatusPassed, pipeline.ReasonCodeNone, "passed SNST"),
			newMoveAction("SNST", ref[:1:4], "healthy", "passed SNST"))
	}
	merged := coalesceEffects(plan)
	if len(merged) != 2 || len(merged[0].Nodes) != nodes || len(merged[1].Nodes) != nodes {
		t.Fatalf("merged = %d actions, want one record and one move over all %d nodes", len(merged), nodes)
	}
	for i := range nodes {
		want := fmt.Sprintf("n%05d", i)
		if merged[0].Nodes[i].Hostname != want || merged[1].Nodes[i].Hostname != want {
			t.Fatalf("node %d = %s / %s, want %s in plan order", i, merged[0].Nodes[i].Hostname, merged[1].Nodes[i].Hostname, want)
		}
		if len(plan[2*i].Nodes) != 1 || len(plan[2*i+1].Nodes) != 1 {
			t.Fatalf("plan action %d was grown by the merge", i)
		}
	}
}

// a node a later seat names pins its records behind that seat, including a
// node a later move folded into an earlier placement seat
func TestCoalesceEffectsOrderGuardSeesJoinedPlacements(t *testing.T) {
	a := []NodeRef{{Hostname: "a", DatacenterNodeID: "d-a"}}
	b := []NodeRef{{Hostname: "b", DatacenterNodeID: "d-b"}}
	passed := func(nodes []NodeRef) PlannedAction {
		return newRecordAction("SNST", nodes, pipeline.NodeTransitionPhasePassed, pipeline.PhaseStatusPassed, pipeline.ReasonCodeNone, "X")
	}
	merged := coalesceEffects([]PlannedAction{
		passed(a),
		newMoveAction("SNST", a, "healthy", "r"),
		newMoveAction("SNST", b, "healthy", "r"),
		passed(b),
	})
	// the second move folds into the first seat naming b, which sits after a's
	// X, so b's X cannot fold into it
	if len(merged) != 3 || len(merged[1].Nodes) != 2 {
		t.Fatalf("merged = %+v, want a's X, one move over a and b, then b's X", merged)
	}
	if merged[2].Kind != ActionRecord || merged[2].Nodes[0].Hostname != "b" {
		t.Errorf("last = %+v, want b's X written after the move", merged[2])
	}
}
