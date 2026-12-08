// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package mcpserver

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/history"
)

func TestHandleNodeStatus(t *testing.T) {
	occurred := time.Date(2026, 11, 30, 10, 0, 0, 0, time.UTC)
	twoRecords := []*history.NodeHistory{
		{ID: 2, OccurredAt: occurred, Hostname: "pool0-01132", EventType: history.EXITED_BREAKFIX, WorkflowID: "wf-2", RunID: "run-2"},
		{ID: 1, OccurredAt: occurred.Add(-time.Hour), Hostname: "pool0-01132", EventType: history.ENTERED_BREAKFIX, WorkflowID: "wf-1", RunID: "run-1", BreakfixID: 7},
	}

	tests := []struct {
		name       string
		params     NodeStatusParams
		total      int
		records    []*history.NodeHistory
		wantFilter history.QueryConditions
		want       NodeStatusResult
		wantErr    string
	}{
		{
			name:       "check defaults",
			params:     NodeStatusParams{NodeID: "pool0-01132"},
			total:      2,
			records:    twoRecords,
			wantFilter: history.QueryConditions{Hostname: "pool0-01132", SortBy: "occurred_at", SortOrder: "desc", Limit: 20},
			want:       NodeStatusResult{NodeID: "pool0-01132", Events: twoRecords},
		},
		{
			name:       "offset pages to older events",
			params:     NodeStatusParams{NodeID: "pool0-01132", Limit: intPtr(2), Offset: intPtr(4)},
			total:      9,
			records:    twoRecords,
			wantFilter: history.QueryConditions{Hostname: "pool0-01132", SortBy: "occurred_at", SortOrder: "desc", Limit: 2, Offset: 4},
			want:       NodeStatusResult{NodeID: "pool0-01132", Events: twoRecords, More: true, NextOffset: 6},
		},
		{
			name:       "node without history returns an empty list",
			params:     NodeStatusParams{NodeID: "pool0-99999"},
			wantFilter: history.QueryConditions{Hostname: "pool0-99999", SortBy: "occurred_at", SortOrder: "desc", Limit: 20},
			want:       NodeStatusResult{NodeID: "pool0-99999", Events: []*history.NodeHistory{}},
		},
		{name: "missing node_id", params: NodeStatusParams{}, wantErr: "node_id is required"},
		{name: "limit below range", params: NodeStatusParams{NodeID: "n", Limit: intPtr(0)}, wantErr: "limit must be from 1 to 100"},
		{name: "limit above range", params: NodeStatusParams{NodeID: "n", Limit: intPtr(101)}, wantErr: "limit must be from 1 to 100"},
		{name: "negative offset", params: NodeStatusParams{NodeID: "n", Offset: intPtr(-1)}, wantErr: "offset must be 0 or more"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var gotFilter history.QueryConditions
			querier := &mockHistoryQueryProvider{
				QueryFunc: func(_ context.Context, filter history.QueryConditions) (int, []*history.NodeHistory, error) {
					gotFilter = filter
					return tt.total, tt.records, nil
				},
			}
			res, _, err := handleNodeStatus(querier)(context.Background(), nil, &tt.params)
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("error = %v, want one containing %q", err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if !reflect.DeepEqual(gotFilter, tt.wantFilter) {
				t.Errorf("query filter = %+v, want %+v", gotFilter, tt.wantFilter)
			}
			got := decodeNodeStatusResult(t, res)
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("result = %+v, want %+v", got, tt.want)
			}
		})
	}
}

func TestHandleNodeStatus_QueryError(t *testing.T) {
	wantErr := errors.New("db down")
	querier := &mockHistoryQueryProvider{
		QueryFunc: func(context.Context, history.QueryConditions) (int, []*history.NodeHistory, error) {
			return 0, nil, wantErr
		},
	}
	_, _, err := handleNodeStatus(querier)(context.Background(), nil, &NodeStatusParams{NodeID: "n"})
	if !errors.Is(err, wantErr) {
		t.Errorf("error = %v, want one wrapping %v", err, wantErr)
	}
}

func decodeNodeStatusResult(t *testing.T, res *mcp.CallToolResult) NodeStatusResult {
	t.Helper()
	if res == nil || len(res.Content) != 1 {
		t.Fatalf("result = %+v, want one content item", res)
	}
	text, ok := res.Content[0].(*mcp.TextContent)
	if !ok {
		t.Fatalf("content type = %T, want *mcp.TextContent", res.Content[0])
	}
	if strings.Contains(text.Text, `"events":null`) {
		t.Errorf("events serialized as null: %s", text.Text)
	}
	var out NodeStatusResult
	if err := json.Unmarshal([]byte(text.Text), &out); err != nil {
		t.Fatalf("decode result: %v", err)
	}
	return out
}
