// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Nodes left under the engine's transient marker: an interrupted delivery or a
// stale quiesce, lifted, finished, or left drained by the one phase its walk
// sits at
package touchless

import (
	"fmt"
	"slices"

	"go.temporal.io/sdk/workflow"
)

type markedReconciliation struct {
	actions []PlannedAction
	moved   []string
}

// reconcileMarked acts once per node under the marker, at the phase its walk
// sits at, so no node is lifted or replayed by two phases
func (m *Module) reconcileMarked(ctx workflow.Context, tick *TickContext, phase phaseSpec, route failureRoute, census *occupantCensus, refs []NodeRef, marked map[string]string) (*markedReconciliation, error) {
	out := &markedReconciliation{}
	if len(refs) == 0 {
		return out, nil
	}
	walked, err := m.walkedByHostname(ctx, tick, refs)
	if err != nil {
		return nil, err
	}
	var read testRead
	readDone := false
	var lifted []NodeRef
	for _, node := range refs {
		owed := walked[node.Hostname]
		facts := markerFacts{ownedHere: owed.ownedBy(phase), inRole: census.discoveredSet[node.Hostname], running: owed.RunningAnywhere}
		if record, known := tick.spec.roles[marked[node.Hostname]]; known {
			facts.destination = record.class
		}
		var plan []PlannedAction
		if facts.ownedHere {
			if !readDone {
				if read, _, err = m.readPhaseSnapshots(ctx, tick, phase, refs); err != nil {
					return nil, err
				}
				readDone = true
			}
			if plan, err = replayDelivery(phase, route, owed, testSettlement(read, node.DatacenterNodeID), marked[node.Hostname]); err != nil {
				return nil, err
			}
			facts.planned = len(plan) > 0
		}
		switch verdict := classifyMarker(facts); verdict {
		case markerLift:
			lifted = append(lifted, node)
		case markerReplay:
			out.actions = append(out.actions, plan...)
			out.moved = append(out.moved, node.Hostname)
		case markerWait:
		default:
			return nil, fmt.Errorf("node %s got unmapped marker verdict %q; refusing a producer bug", node.Hostname, verdict)
		}
	}
	out.actions = append(out.actions, planStaleQuiesceResumes(phase, lifted)...)
	return out, nil
}

// markedNodes narrows the discovered and misplaced nodes to those drained
// under the engine's own marker, with the role each marker names
func (m *Module) markedNodes(ctx workflow.Context, tick *TickContext, discovered *DiscoverResult, census *occupantCensus) ([]NodeRef, map[string]string, error) {
	refs := make([]NodeRef, 0, len(discovered.Nodes))
	for _, node := range discovered.Nodes {
		refs = append(refs, node.NodeRef)
	}
	for _, hostname := range census.misplaced() {
		if census.ids[hostname] != "" {
			refs = append(refs, NodeRef{Hostname: hostname, DatacenterNodeID: census.ids[hostname]})
		}
	}
	roles, err := tick.deps.Placement.EngineQuiescedNodes(ctx, hostnamesOf(refs))
	if err != nil {
		return nil, nil, err
	}
	refs = slices.DeleteFunc(refs, func(node NodeRef) bool {
		_, isMarked := roles[node.Hostname]
		return !isMarked
	})
	return refs, roles, nil
}
