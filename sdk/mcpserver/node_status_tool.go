// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package mcpserver

import (
	"context"
	"errors"
	"fmt"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/history"
)

type nodeEventQuerier interface {
	Query(ctx context.Context, filter history.QueryConditions) (int, []*history.NodeHistory, error)
}

const (
	nodeStatusDefaultLimit = 20
	nodeStatusMaxLimit     = 100
)

var nodeStatusTool = &mcp.Tool{
	Name:        "node_status",
	Description: "Get the most recent history events of one node, newest first. Each event has id, occurred_at, event_type, workflow_id, run_id, breakfix_id and tags. Request: node_id (hostname, required), limit (1 to 100, default 20), offset (default 0). Response: node_id, events, more, next_offset. To get older events, send next_offset as offset when more is true.",
}

type NodeStatusParams struct {
	NodeID string `json:"node_id" jsonschema:"Node hostname, for example pool0-01132. Required."`
	Limit  *int   `json:"limit,omitempty" jsonschema:"Number of events to return, from 1 to 100. Default 20."`
	Offset *int   `json:"offset,omitempty" jsonschema:"Number of newer events to skip. Default 0."`
}

// NodeStatusResult is the MCP response for the node_status tool. More is true
// when the node has events older than the last returned one; NextOffset is then
// the offset of the next page.
type NodeStatusResult struct {
	NodeID     string                 `json:"node_id"`
	Events     []*history.NodeHistory `json:"events"`
	More       bool                   `json:"more"`
	NextOffset int                    `json:"next_offset,omitempty"`
}

// handleNodeStatus returns the MCP tool handler for node_status. It reads the
// same records as GET /api/v1/history/query with hostname, sort_by=occurred_at,
// sort_order=desc, limit and offset, which is what the BreakFix TypeScript
// MCP's maestro_node_status sent.
func handleNodeStatus(querier nodeEventQuerier) func(context.Context, *mcp.CallToolRequest, *NodeStatusParams) (*mcp.CallToolResult, any, error) {
	return func(ctx context.Context, req *mcp.CallToolRequest, params *NodeStatusParams) (*mcp.CallToolResult, any, error) {
		if params.NodeID == "" {
			return nil, nil, errors.New("node_id is required")
		}
		limit := nodeStatusDefaultLimit
		if params.Limit != nil {
			limit = *params.Limit
		}
		if limit < 1 || limit > nodeStatusMaxLimit {
			return nil, nil, fmt.Errorf("limit must be from 1 to %d, got %d", nodeStatusMaxLimit, limit)
		}
		offset := 0
		if params.Offset != nil {
			offset = *params.Offset
		}
		if offset < 0 {
			return nil, nil, fmt.Errorf("offset must be 0 or more, got %d", offset)
		}

		total, records, err := querier.Query(ctx, history.QueryConditions{
			Hostname:  params.NodeID,
			SortBy:    "occurred_at",
			SortOrder: "desc",
			Limit:     limit,
			Offset:    offset,
		})
		if err != nil {
			return nil, nil, fmt.Errorf("query node history: %w", err)
		}

		out := NodeStatusResult{
			NodeID: params.NodeID,
			Events: records,
			More:   offset+len(records) < total,
		}
		if out.Events == nil {
			out.Events = []*history.NodeHistory{}
		}
		if out.More {
			out.NextOffset = offset + len(records)
		}
		return jsonToolResult(out)
	}
}
