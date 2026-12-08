// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Tests for the on_return fold: credit and retest_phase
package touchless

import (
	"testing"
	"time"
)

// creditRoute is a phase routed to an awaited-failure destination under
// on_return credit — the only shape returnPolicyFor ever credits against
func creditRoute() failureRoute {
	return failureRoute{routed: true, destination: role{class: roleClassAwaitedFailure}, onReturn: returnCredit}
}

// retestRoute is the same destination under on_return retest_phase
func retestRoute() failureRoute {
	return failureRoute{routed: true, destination: role{class: roleClassAwaitedFailure}, onReturn: returnRetestPhase}
}

var creditNode = NodeRef{Hostname: "n1", DatacenterNodeID: "d1"}

// exited requires the exit strictly newer than the entry: an exit recorded
// at (or before) the entry it supposedly closes is not a completed round-trip
func TestRemediationEventsExitedRequiresNewerExit(t *testing.T) {
	at := time.Unix(1000, 0)
	tests := []struct {
		name string
		r    remediationEvents
		want bool
	}{
		{"exit newer than entry", remediationEvents{EnteredAt: at, ExitedAt: at.Add(time.Second)}, true},
		{"exit equal to entry", remediationEvents{EnteredAt: at, ExitedAt: at}, false},
		{"exit older than entry", remediationEvents{EnteredAt: at, ExitedAt: at.Add(-time.Second)}, false},
		{"no entry on record", remediationEvents{ExitedAt: at}, true},
		{"no exit on record", remediationEvents{EnteredAt: at}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.r.exited(); got != tt.want {
				t.Errorf("exited() = %v, want %v", got, tt.want)
			}
		})
	}
}

// rule: a failed-under-cap node (not yet exhausted) with a newer exit is
// credited whatever the evidence says — credit does not require a settled
// exhaustion
func TestReturnPolicyForCreditsFailedUnderCap(t *testing.T) {
	failedAt := time.Unix(1000, 0)
	status := nodeTestStatus{LatestEvent: EventFailed, LastEventAt: failedAt, NumberOfRuns: 1}
	remediation := remediationEvents{ExitedAt: failedAt.Add(time.Hour)}
	if returnPolicyFor(creditRoute(), status, remediation) != returnCredit {
		t.Error("want the under-cap failure credited")
	}
}

// rule: NONE is not a verdict — a node that never ran the routed test never
// credits, even beside a usable remediation exit newer than its zero
// timestamp (blockingTerminalEvents excludes EventNone; blockingEvents does not)
func TestReturnPolicyForNeverRanNoCredit(t *testing.T) {
	status := nodeTestStatus{LatestEvent: EventNone, NumberOfRuns: 0}
	remediation := remediationEvents{ExitedAt: time.Unix(2000, 0)}
	if returnPolicyFor(creditRoute(), status, remediation) == returnCredit {
		t.Error("want a never-ran status not credited")
	}
}

// rule: a phase with no on_fail edge never credits, whatever attestation the
// node carries — an exhausted failure there stays a settled exhaustion
func TestReturnPolicyForNoOnFailEdgeNoCredit(t *testing.T) {
	failedAt := time.Unix(1000, 0)
	status := nodeTestStatus{LatestEvent: EventFailed, LastEventAt: failedAt, NumberOfRuns: 2}
	remediation := remediationEvents{ExitedAt: failedAt.Add(time.Hour)}
	if returnPolicyFor(failureRoute{}, status, remediation) == returnCredit {
		t.Error("want no edge, no policy, no credit")
	}
}

// rule: a node with no evidence at the routed phase owes it like a new node,
// whatever exit attestation it carries — credit never mints evidence.
// planPhaseEvidence never calls returnPolicyFor for an absent status; this pins
// that boundary at the fold that consults it
func TestPlanPhaseEvidenceNoEvidenceNotCredited(t *testing.T) {
	phase := readerPhase()
	remediation := map[string]remediationEvents{"n1": {ExitedAt: time.Unix(2000, 0)}}
	snapshots, err := planPhaseEvidence(phase, []NodeRef{creditNode}, testRead{Test: readerTest()}, remediation, creditRoute(), nil)
	if err != nil {
		t.Fatalf("planPhaseEvidence: %v", err)
	}
	if snapshots[0].ReturnPolicy == returnCredit {
		t.Errorf("snapshot = %+v, want no credit minted from an exit alone", snapshots[0])
	}
}

// rule: a settled pass is never flagged, whatever the exit attestation says
// — credit only ever touches blocking evidence, a pass needs no crediting
func TestReturnPolicyForPassedNeverCredited(t *testing.T) {
	passedAt := time.Unix(1000, 0)
	status := nodeTestStatus{LatestEvent: EventPassed, LastEventAt: passedAt, NumberOfRuns: 1}
	remediation := remediationEvents{ExitedAt: passedAt.Add(time.Hour)}
	if returnPolicyFor(creditRoute(), status, remediation) == returnCredit {
		t.Error("want a pass never credited")
	}
}

// rule: a canceled run is never flagged either — the same non-blocking rule
// as a pass, whatever the exit attestation says
func TestReturnPolicyForCanceledNeverCredited(t *testing.T) {
	canceledAt := time.Unix(1000, 0)
	status := nodeTestStatus{LatestEvent: EventCanceled, LastEventAt: canceledAt, NumberOfRuns: 1}
	remediation := remediationEvents{ExitedAt: canceledAt.Add(time.Hour)}
	if returnPolicyFor(creditRoute(), status, remediation) == returnCredit {
		t.Error("want a canceled run never credited")
	}
}

// rule: the second routing credits only against the latest failure — an
// earlier cycle's stale exit is irrelevant once the phase carries a fresh one
func TestReturnPolicyForSecondRoutingCreditsLatestFailureOnly(t *testing.T) {
	// the phase's own evidence read always reports its newest event; a
	// prior cycle's failure is not separately visible here
	latestFailureAt := time.Unix(5000, 0)
	status := nodeTestStatus{LatestEvent: EventFailed, LastEventAt: latestFailureAt, NumberOfRuns: 1}
	remediation := remediationEvents{ExitedAt: latestFailureAt.Add(time.Minute)}
	if returnPolicyFor(creditRoute(), status, remediation) != returnCredit {
		t.Error("want the second cycle's own newer exit to credit its own latest failure")
	}
}

// rule: a stale exit older than the failure it would credit settles nothing
func TestReturnPolicyForStaleExitCreditsNothing(t *testing.T) {
	failedAt := time.Unix(5000, 0)
	status := nodeTestStatus{LatestEvent: EventFailed, LastEventAt: failedAt, NumberOfRuns: 1}
	remediation := remediationEvents{ExitedAt: failedAt.Add(-time.Hour)}
	if returnPolicyFor(creditRoute(), status, remediation) == returnCredit {
		t.Error("want a stale exit (older than the failure) to credit nothing")
	}
}

// rule: missing ENTERED reads as -infinity, older than everything, so a real
// exit still credits — remediation attesting only the exit is not disqualified
func TestReturnPolicyForMissingEnteredCreditsNormally(t *testing.T) {
	failedAt := time.Unix(1000, 0)
	status := nodeTestStatus{LatestEvent: EventFailed, LastEventAt: failedAt, NumberOfRuns: 1}
	remediation := remediationEvents{ExitedAt: failedAt.Add(time.Hour)} // EnteredAt zero
	if returnPolicyFor(creditRoute(), status, remediation) != returnCredit {
		t.Error("want a missing ENTERED to credit exactly like a normal round trip")
	}
}

// rule: a manual re-run after the return that fails is newer than the exit,
// so the fold credits nothing and the node exhausts under its own cap again
func TestReturnPolicyForRerunFailsNewerThanExitNoCredit(t *testing.T) {
	exitAt := time.Unix(1000, 0)
	rerunFailedAt := exitAt.Add(time.Hour)
	status := nodeTestStatus{LatestEvent: EventFailed, LastEventAt: rerunFailedAt, NumberOfRuns: 2}
	remediation := remediationEvents{ExitedAt: exitAt}
	if returnPolicyFor(creditRoute(), status, remediation) == returnCredit {
		t.Error("want the newer manual failure to credit nothing")
	}
	decided, err := decideDisposition(nodePhaseSnapshot{NodeRef: creditNode, LatestEvent: EventFailed, NumberOfRuns: 2}, 2)
	if err != nil {
		t.Fatalf("decideDisposition: %v", err)
	}
	if decided != dispositionSettledExhausted {
		t.Errorf("disposition = %s, want the node to exhaust under its own cap again", decided)
	}
}

// rule: a manual re-run that passes is a settled pass and credit is moot —
// decideDisposition never even consults the return policy for a pass
func TestReturnPolicyForRerunPassesCreditMoot(t *testing.T) {
	exitAt := time.Unix(1000, 0)
	rerunPassedAt := exitAt.Add(time.Hour)
	// EventPassed is never blocking, so returnPolicyFor is moot here too;
	// decideDisposition settles on the pass before it would ever ask
	status := nodeTestStatus{LatestEvent: EventPassed, LastEventAt: rerunPassedAt, NumberOfRuns: 2}
	remediation := remediationEvents{ExitedAt: exitAt}
	if returnPolicyFor(creditRoute(), status, remediation) == returnCredit {
		t.Error("want a pass never credited")
	}
	decided, err := decideDisposition(nodePhaseSnapshot{NodeRef: creditNode, LatestEvent: EventPassed, NumberOfRuns: 2}, 2)
	if err != nil {
		t.Fatalf("decideDisposition: %v", err)
	}
	if decided != dispositionSettledPass {
		t.Errorf("disposition = %s, want a settled pass regardless of any credit verdict", decided)
	}
}

// rule: an operator reset leaves the credit standing when it predates the
// exit; the store's own reset cutoff (applyResets) already handles the
// voided half before the fold ever runs, so only that half is pinned here
func TestReturnPolicyForResetOlderThanExitLeavesCreditStanding(t *testing.T) {
	failedAt := time.Unix(1000, 0)
	status := nodeTestStatus{LatestEvent: EventFailed, LastEventAt: failedAt, NumberOfRuns: 1}
	remediation := remediationEvents{ExitedAt: failedAt.Add(time.Hour)}
	if returnPolicyFor(creditRoute(), status, remediation) != returnCredit {
		t.Error("want the credit to stand: no reset postdates the exit here")
	}
}

// rule: a node still in remediation (its newest breakfix event is an entry,
// not a usable exit) is never credited, whatever the routed phase's evidence
func TestReturnPolicyForStillInRemediationNotCredited(t *testing.T) {
	failedAt := time.Unix(1000, 0)
	status := nodeTestStatus{LatestEvent: EventFailed, LastEventAt: failedAt, NumberOfRuns: 1}
	// EnteredAt newer than ExitedAt: still in remediation, not returned
	remediation := remediationEvents{EnteredAt: failedAt.Add(time.Hour), ExitedAt: failedAt.Add(30 * time.Minute)}
	if returnPolicyFor(creditRoute(), status, remediation) == returnCredit {
		t.Error("want no credit: the node is still in remediation")
	}
}

// rule: a phase routed to an unhealthy (never-return) destination never
// credits, whatever exit attestation the node carries — credit is only for
// destinations nodes actually return from
func TestReturnPolicyForUnhealthyDestinationNeverCredited(t *testing.T) {
	failedAt := time.Unix(1000, 0)
	status := nodeTestStatus{LatestEvent: EventFailed, LastEventAt: failedAt, NumberOfRuns: 1}
	remediation := remediationEvents{ExitedAt: failedAt.Add(time.Hour)}
	route := failureRoute{routed: true, destination: role{class: roleClassUnhealthyFailure}}
	if returnPolicyFor(route, status, remediation) == returnCredit {
		t.Error("want no credit: the destination never returns, whatever the exit attestation says")
	}
}
