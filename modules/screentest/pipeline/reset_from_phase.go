// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package pipeline

import (
	"context"
	"fmt"
	"maps"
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
	DomainName              string // Single-domain payloads recorded before cross-domain resets.
	DomainByHostname        map[string]string
	DatacenterNodeIDs       []string
	DatacenterNodeHostnames map[string]string
	CreatedBy               string
	ResetAt                 time.Time
}

// ResetDomainFromPhase records one phase reset across all selected nodes and suites.
// The cutoffs also cover tests without history, so a node never needs a synthetic pass or state row.
func ResetDomainFromPhase(ctx context.Context, tx pgx.Tx, args ResetDomainFromPhaseArgs, scope PipelineScope, phases []PhaseValidators) error {
	reset, err := preparePhaseReset(args, scope, phases)
	if err != nil {
		return err
	}
	return reset.apply(ctx, tx)
}

type preparedPhaseReset struct {
	args          ResetDomainFromPhaseArgs
	scope         PipelineScope
	phases        []string
	cutoffs       []insertScreentestResetsArgs
	nodesByDomain map[string][]string
}

func preparePhaseReset(args ResetDomainFromPhaseArgs, scope PipelineScope, phases []PhaseValidators) (*preparedPhaseReset, error) {
	if err := scope.Validate(); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrResetValidation, err)
	}
	if strings.TrimSpace(args.CreatedBy) == "" || args.ResetAt.IsZero() || len(args.DatacenterNodeIDs) == 0 || len(phases) == 0 {
		return nil, fmt.Errorf("%w: actor, reset time, nodes and phases are required", ErrResetValidation)
	}
	reset := &preparedPhaseReset{args: args, scope: scope, phases: make([]string, 0, len(phases))}
	reset.nodesByDomain = make(map[string][]string)
	for _, id := range args.DatacenterNodeIDs {
		domain := args.DomainName
		if args.DomainByHostname != nil {
			domain = args.DomainByHostname[args.DatacenterNodeHostnames[id]]
		}
		if strings.TrimSpace(domain) == "" {
			return nil, fmt.Errorf("%w: missing topology domain for node %q", ErrResetValidation, id)
		}
		reset.nodesByDomain[domain] = append(reset.nodesByDomain[domain], id)
	}
	for _, part := range phases {
		if !part.Phase.Valid() || part.Phase == PhaseNone || len(part.Validators) == 0 {
			return nil, fmt.Errorf("%w: invalid reset phase %q or empty validator list", ErrResetValidation, part.Phase)
		}
		reset.phases = append(reset.phases, string(part.Phase))
		for _, validator := range part.Validators {
			if strings.TrimSpace(validator.ScriptName) == "" || strings.TrimSpace(validator.WorkflowName) == "" {
				return nil, fmt.Errorf("%w: incomplete validator in phase %s", ErrResetValidation, part.Phase)
			}
			reset.cutoffs = append(reset.cutoffs, insertScreentestResetsArgs{
				Scope: scope, DatacenterNodeIDs: args.DatacenterNodeIDs, ResetAt: args.ResetAt,
				TestScriptName: validator.ScriptName, TestWorkflowName: testnames.NormalizeTestWorkflowName(validator.WorkflowName),
				SuiteName: validator.SuiteName, ResetPhase: part.Phase,
			})
		}
	}
	return reset, nil
}

func (reset *preparedPhaseReset) apply(ctx context.Context, tx pgx.Tx) error {
	args := reset.args
	tenant, err := resolveTenantFromContext(ctx)
	if err != nil {
		return err
	}
	if _, err = getNodeStatesForUpdate(ctx, tx, args.DatacenterNodeIDs, reset.scope); err != nil {
		return err
	}
	handoffs, err := GetNodeLastTransitions(ctx, tx, LatestHandoffArgs(reset.scope, args.DatacenterNodeIDs))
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
	for _, cutoff := range reset.cutoffs {
		if err = insertScreentestResets(ctx, tx, args.CreatedBy, cutoff); err != nil {
			return err
		}
	}
	target := PhaseType(reset.phases[0])
	for _, domain := range slices.Sorted(maps.Keys(reset.nodesByDomain)) {
		if err = InsertResetTransitions(ctx, tx, reset.scope, reset.nodesByDomain[domain], args.DatacenterNodeHostnames, domain, "", args.CreatedBy, target, args.ResetAt); err != nil {
			return err
		}
	}
	return rewindNodeStateFromPhase(ctx, tx, tenant, reset.scope, args.DatacenterNodeIDs, reset.phases, args.ResetAt)
}

// ResetRegisteredDomainFromPhase prepares cutoffs from the registered spec before opening the write transaction.
// The caller supplies the phase parser because the touchless spec package depends on pipeline.
func ResetRegisteredDomainFromPhase(ctx context.Context, db txBeginner, args ResetDomainFromPhaseArgs, resolvePhasesToReset func(map[string]any, PhaseType) ([]PhaseValidators, error)) ([]string, error) {
	registration, err := readRegisteredSpecByName(ctx, db, args.PipelineName, true)
	if err != nil {
		return nil, err
	}
	if registration == nil || registration.spec == nil {
		return nil, fmt.Errorf("%w: no registered spec for pipeline %q", ErrResetValidation, args.PipelineName)
	}
	phases, err := resolvePhasesToReset(registration.spec, args.Phase)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrResetValidation, err)
	}
	reset, err := preparePhaseReset(args, registration.scope, phases)
	if err != nil {
		return nil, err
	}
	tx, err := db.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	current, err := readRegisteredSpecByName(ctx, tx, args.PipelineName, false)
	if err != nil {
		return nil, err
	}
	if current == nil || current.scope != registration.scope || current.digest != registration.digest {
		return nil, fmt.Errorf("pipeline %q registration changed while preparing phase reset", args.PipelineName)
	}
	if err = reset.apply(ctx, tx); err != nil {
		return nil, err
	}
	if err = tx.Commit(ctx); err != nil {
		return nil, err
	}
	return reset.phases, nil
}
