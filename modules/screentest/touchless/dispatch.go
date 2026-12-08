// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package touchless

import (
	"fmt"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/sharedresultstore"
)

const dispatchSenderTouchless = "maestro/touchless"

func dispatchLaunchArgs(ctx workflow.Context, req LaunchRequest, launchableHostnames []string, launchSequence uint64) (map[string]any, error) {
	if len(req.Invocations) == 0 {
		return nil, nil
	}
	if ctx == nil {
		return nil, fmt.Errorf("dispatch launch for phase %s has no workflow context", req.Phase)
	}
	launchableNodes, err := dispatchLaunchableNodes(req.Nodes, launchableHostnames)
	if err != nil {
		return nil, fmt.Errorf("dispatch launch for phase %s: %w", req.Phase, err)
	}
	contract, err := sharedresultstore.BuildDispatchContract(sharedresultstore.DispatchContractInput{
		RunID:          workflow.GetInfo(ctx).WorkflowExecution.RunID,
		LaunchSequence: launchSequence,
		SentAt:         workflow.Now(ctx),
		SuiteName:      string(req.Phase),
		Sender:         dispatchSenderTouchless,
		Nodes:          dispatchNodes(launchableNodes),
		Invocations:    dispatchInvocations(req.Invocations),
	})
	if err != nil {
		return nil, err
	}
	return map[string]any{sharedresultstore.DispatchContractLaunchArg: contract}, nil
}

func dispatchLaunchableNodes(planned []NodeRef, launchableHostnames []string) ([]NodeRef, error) {
	byHostname := make(map[string]NodeRef, len(planned))
	for _, node := range planned {
		if _, duplicate := byHostname[node.Hostname]; duplicate {
			return nil, fmt.Errorf("planned target names hostname %q twice", node.Hostname)
		}
		byHostname[node.Hostname] = node
	}
	launchable := make([]NodeRef, 0, len(launchableHostnames))
	seen := make(map[string]bool, len(launchableHostnames))
	for _, hostname := range launchableHostnames {
		if seen[hostname] {
			return nil, fmt.Errorf("can_launch returned hostname %q twice", hostname)
		}
		node, found := byHostname[hostname]
		if !found {
			return nil, fmt.Errorf("can_launch returned unplanned hostname %q", hostname)
		}
		seen[hostname] = true
		launchable = append(launchable, node)
	}
	if len(launchable) == 0 {
		return nil, fmt.Errorf("can_launch returned no target nodes")
	}
	return launchable, nil
}

func dispatchNodes(nodes []NodeRef) []sharedresultstore.DispatchNode {
	out := make([]sharedresultstore.DispatchNode, len(nodes))
	for i, node := range nodes {
		out[i] = sharedresultstore.DispatchNode{Hostname: node.Hostname, DatacenterNodeID: node.DatacenterNodeID}
	}
	return out
}

func dispatchInvocations(invocations []specInvocation) []sharedresultstore.DispatchInvocation {
	out := make([]sharedresultstore.DispatchInvocation, len(invocations))
	for i, invocation := range invocations {
		// a conversion, so a field added to one side fails to compile until the other follows
		out[i] = sharedresultstore.DispatchInvocation(invocation)
	}
	return out
}
