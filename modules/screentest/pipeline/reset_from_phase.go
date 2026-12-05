// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package pipeline

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/testnames"
)

// PhaseValidators lists the validators whose results count toward a pipeline phase.
type PhaseValidators struct {
	Phase      PhaseType
	Validators []Validator
}

// ResetDomainFromPhaseArgs keeps the node selection and cutoff stable across activity attempts.
type ResetDomainFromPhaseArgs struct {
	PipelineName            string
	Phase                   PhaseType
	DomainName              string
	DatacenterNodeIDs       []string
	DatacenterNodeHostnames map[string]string
	CreatedBy               string
	ResetAt                 time.Time
}

// ResetDomainFromPhase records one phase reset across all selected nodes and suites.
// The cutoffs also cover tests without history, so a node never needs a synthetic pass or state row.
func ResetDomainFromPhase(ctx context.Context, tx pgx.Tx, args ResetDomainFromPhaseArgs, scope PipelineScope, phases []PhaseValidators) error {
	if err := scope.Validate(); err != nil {
		return fmt.Errorf("%w: %w", ErrResetValidation, err)
	}
	if strings.TrimSpace(args.DomainName) == "" || strings.TrimSpace(args.CreatedBy) == "" || args.ResetAt.IsZero() || len(args.DatacenterNodeIDs) == 0 || len(phases) == 0 {
		return fmt.Errorf("%w: domain, actor, reset time, nodes and phases are required", ErrResetValidation)
	}
	tenant, err := resolveTenantFromContext(ctx)
	if err != nil {
		return err
	}
	if _, err = getNodeStatesForUpdate(ctx, tx, args.DatacenterNodeIDs, scope); err != nil {
		return err
	}
	handoffs, err := GetNodeLastTransitions(ctx, tx, LatestHandoffArgs(scope, args.DatacenterNodeIDs))
	if err != nil {
		return err
	}
	var away []string
	for _, handoff := range handoffs {
		if handoff.TransitionType == NodeTransitionRoutedToBreakfix {
			host := args.DatacenterNodeHostnames[handoff.DatacenterNodeID]
			if host == "" {
				host = handoff.DatacenterNodeID
			}
			away = append(away, host)
		}
	}
	if len(away) != 0 {
		slices.Sort(away)
		return fmt.Errorf("%w: outstanding breakfix handoff for %s; retry after the pipeline records the return", ErrResetValidation, strings.Join(away, ", "))
	}
	names := make([]string, 0, len(phases))
	for _, part := range phases {
		if !part.Phase.Valid() || part.Phase == PhaseNone || len(part.Validators) == 0 {
			return fmt.Errorf("%w: invalid reset phase %q or empty validator list", ErrResetValidation, part.Phase)
		}
		names = append(names, string(part.Phase))
		for _, validator := range part.Validators {
			if strings.TrimSpace(validator.ScriptName) == "" || strings.TrimSpace(validator.WorkflowName) == "" {
				return fmt.Errorf("%w: incomplete validator in phase %s", ErrResetValidation, part.Phase)
			}
			err = insertScreentestResets(ctx, tx, args.CreatedBy, insertScreentestResetsArgs{
				Scope: scope, DatacenterNodeIDs: args.DatacenterNodeIDs, ResetAt: args.ResetAt,
				TestScriptName: validator.ScriptName, TestWorkflowName: testnames.NormalizeTestWorkflowName(validator.WorkflowName),
				SuiteName: validator.SuiteName, ResetPhase: part.Phase,
			})
			if err != nil {
				return err
			}
		}
	}
	target := phases[0].Phase
	if err = InsertResetTransitions(ctx, tx, scope, args.DatacenterNodeIDs, args.DatacenterNodeHostnames, args.DomainName, "", args.CreatedBy, target, args.ResetAt); err != nil {
		return err
	}
	return rewindNodeStateFromPhase(ctx, tx, tenant, scope, args.DatacenterNodeIDs, names, args.ResetAt)
}

// ResetRegisteredDomainFromPhase resolves the registered spec and applies its cutoffs in one transaction.
// The caller supplies the phase parser because the touchless spec package depends on pipeline.
func ResetRegisteredDomainFromPhase(ctx context.Context, db txBeginner, args ResetDomainFromPhaseArgs, resolvePhasesToReset func(map[string]any, PhaseType) ([]PhaseValidators, error)) ([]string, error) {
	tx, err := db.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	scope, spec, err := RegisteredSpecByName(ctx, tx, args.PipelineName)
	if err != nil {
		return nil, err
	}
	if spec == nil {
		return nil, fmt.Errorf("%w: no registered spec for pipeline %q", ErrResetValidation, args.PipelineName)
	}
	phases, err := resolvePhasesToReset(spec, args.Phase)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrResetValidation, err)
	}
	if err = ResetDomainFromPhase(ctx, tx, args, scope, phases); err != nil {
		return nil, err
	}
	if err = tx.Commit(ctx); err != nil {
		return nil, err
	}
	names := make([]string, len(phases))
	for i, part := range phases {
		names[i] = string(part.Phase)
	}
	return names, nil
}
