// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package touchless

import (
	"encoding/json"
	"fmt"
	"reflect"
	"testing"

	"github.com/neilotoole/slogt"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/sdk/converter"
	temporallog "go.temporal.io/sdk/log"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/sharedresultstore"
	v3 "github.com/dsx-ai-factory/remediation-orchestrator/validation/schemas/3.0.0"
)

type dispatchTestIDs struct {
	MessageID     string
	CorrelationID string
	InvocationIDs []string
}

func TestDispatchIDsReplayAndReset(t *testing.T) {
	const workflowName = "dispatch-ids-replay"
	input := validDispatchBuildInput()
	// A repeated reference still needs two distinct invocation identities.
	input.Invocations = []specInvocation{input.Invocations[0], input.Invocations[0]}
	action := newLaunchAction(pipeline.PhaseSNST, groupingUnitNode, input.Nodes,
		"screen.star", "screen_contract_dispatch_phase",
		"rack-a", 1, 0, nil, nil, input.Invocations)
	// Pin the derivation independently of the implementation: changing a
	// namespace or purpose label must not silently change IDs on replay.
	tests := []struct {
		name     string
		runID    string
		expected []dispatchTestIDs
	}{
		{
			name:  "initial run",
			runID: dispatchTestRunID,
			expected: []dispatchTestIDs{
				{
					MessageID:     "7a15ffdf-3526-5a6f-992a-1f27eccac88e",
					CorrelationID: "13996a73-5e84-5aaf-a0b3-8f71a4f9137f",
					InvocationIDs: []string{"d902cd8e-9adb-53d0-87f0-15e6229e4380", "218da6b5-5da3-5a62-b953-73cbaf30eb2c"},
				},
				{
					MessageID:     "5ea59b10-72f0-5b56-b241-926737b55a6f",
					CorrelationID: "11cdf4f4-229a-5ef6-8170-5ec2db0755e5",
					InvocationIDs: []string{"d6aaa5ed-a49a-5b92-b000-19343085a25e", "2659bdc6-6c38-52e4-98a4-e91c9ebaaa38"},
				},
			},
		},
		{
			name:  "reset run",
			runID: dispatchTestResetRunID,
			expected: []dispatchTestIDs{
				{
					MessageID:     "0f3e31b8-874e-539e-a2b1-f8338d7a1628",
					CorrelationID: "376e2008-14c2-53a4-9fda-15c759f422ca",
					InvocationIDs: []string{"e7877f1e-dc13-51ee-81aa-b5204ae7e90c", "7d36b560-d935-523b-9f49-03321f5c1c69"},
				},
				{
					MessageID:     "3daacd4f-e20c-5e46-bbd3-370eb0a0370b",
					CorrelationID: "2bdb2c78-0e25-5b76-8100-2e656b2f6ae8",
					InvocationIDs: []string{"c1b821e7-c77c-512c-bcd8-6e725b3f793a", "cacaa136-cb18-51cb-a9c2-7b217a2490cc"},
				},
			},
		},
	}

	hist := dispatchIDReplayHistory(t, workflowName)
	// Reset preserves the historical OriginalExecutionRunId, but a new
	// current RunID must give every dispatch identity a new namespace.
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for range 2 {
				replayer := worker.NewWorkflowReplayer()
				replayer.RegisterWorkflowWithOptions(func(ctx workflow.Context) error {
					module := dispatchTestModule()
					launcher := newScreentestLauncher(module, validBindings())
					if err := launcher.ResolveTest(ctx, action.Phase, suite{
						ScriptName: action.TestScriptName, WorkflowName: action.TestWorkflowName, Invocations: action.Invocations,
					}); err != nil {
						return err
					}
					deps := newFakeCluster().deps()
					deps.ScreenTest = launcher
					executor := newExecutor(deps)
					for range 2 {
						// Separate executor passes model batch/phase boundaries;
						// neither the action nor a fresh pacing state is unique.
						if _, err := executor.run(ctx, liveScope(t), 42, []PlannedAction{action}, &launchPacing{}); err != nil {
							return err
						}
					}
					if len(module.started) != 2 {
						return fmt.Errorf("launch argument calls = %d, want 2", len(module.started))
					}
					for i, started := range module.started {
						if started.WorkflowIDPipelineName != "" {
							return fmt.Errorf("recorded launch %d changed its workflow naming to %q", i, started.WorkflowIDPipelineName)
						}
						contract, present := started.LaunchArgs[sharedresultstore.DispatchContractLaunchArg].(string)
						if !present || contract == "" {
							return fmt.Errorf("launch %d has no dispatch contract", i)
						}
						var message v3.TestInvocationMessage
						if err := json.Unmarshal([]byte(contract), &message); err != nil {
							return err
						}
						got := dispatchTestIDs{MessageID: message.MessageID, CorrelationID: message.CorrelationID}
						for _, invocation := range message.TestInvocation.Invocations {
							got.InvocationIDs = append(got.InvocationIDs, invocation.InvocationID)
						}
						if !reflect.DeepEqual(got, tt.expected[i]) {
							return fmt.Errorf("launch %d ids = %+v, want %+v", i, got, tt.expected[i])
						}
					}
					return nil
				}, workflow.RegisterOptions{Name: workflowName})
				if err := replayer.ReplayWorkflowHistoryWithOptions(temporallog.NewStructuredLogger(slogt.New(t)), hist,
					worker.ReplayWorkflowHistoryOptions{OriginalExecution: workflow.Execution{ID: workflowName, RunID: tt.runID}}); err != nil {
					t.Fatalf("replay dispatch IDs: %v", err)
				}
			}
		})
	}
}

// Only the launcher's existing parallelism reads require markers; dispatch
// identities must replay without recording their own SideEffects.
func dispatchIDReplayHistory(t *testing.T, workflowName string) *historypb.History {
	t.Helper()
	events := []*historypb.HistoryEvent{
		{
			EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
			Attributes: &historypb.HistoryEvent_WorkflowExecutionStartedEventAttributes{
				WorkflowExecutionStartedEventAttributes: &historypb.WorkflowExecutionStartedEventAttributes{
					WorkflowType:           &commonpb.WorkflowType{Name: workflowName},
					TaskQueue:              &taskqueuepb.TaskQueue{Name: "dispatch-replay"},
					OriginalExecutionRunId: dispatchTestRunID,
				},
			},
		},
		{
			EventType: enumspb.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED,
			Attributes: &historypb.HistoryEvent_WorkflowTaskScheduledEventAttributes{
				WorkflowTaskScheduledEventAttributes: &historypb.WorkflowTaskScheduledEventAttributes{},
			},
		},
		{EventType: enumspb.EVENT_TYPE_WORKFLOW_TASK_STARTED},
		{
			EventType: enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED,
			Attributes: &historypb.HistoryEvent_WorkflowTaskCompletedEventAttributes{
				WorkflowTaskCompletedEventAttributes: &historypb.WorkflowTaskCompletedEventAttributes{
					ScheduledEventId: 2, StartedEventId: 3,
				},
			},
		},
	}
	for i := int64(1); i <= 2; i++ {
		id, err := converter.GetDefaultDataConverter().ToPayloads(i)
		if err != nil {
			t.Fatal(err)
		}
		data, err := converter.GetDefaultDataConverter().ToPayloads(defaultMaxParallelTests)
		if err != nil {
			t.Fatal(err)
		}
		events = append(events, &historypb.HistoryEvent{
			EventType: enumspb.EVENT_TYPE_MARKER_RECORDED,
			Attributes: &historypb.HistoryEvent_MarkerRecordedEventAttributes{
				MarkerRecordedEventAttributes: &historypb.MarkerRecordedEventAttributes{
					MarkerName: "SideEffect", WorkflowTaskCompletedEventId: 4,
					Details: map[string]*commonpb.Payloads{"side-effect-id": id, "data": data},
				},
			},
		})
	}
	events = append(events, &historypb.HistoryEvent{
		EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED,
		Attributes: &historypb.HistoryEvent_WorkflowExecutionCompletedEventAttributes{
			WorkflowExecutionCompletedEventAttributes: &historypb.WorkflowExecutionCompletedEventAttributes{WorkflowTaskCompletedEventId: 4},
		},
	})
	for i, event := range events {
		event.EventId = int64(i + 1)
		event.EventTime = timestamppb.New(validDispatchBuildInput().SentAt)
	}
	return &historypb.History{Events: events}
}
