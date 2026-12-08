// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package screentest

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strings"
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/touchless"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/slurm/slurmutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/identity"
)

func (sta *screentestActivities) resetDomainFromPhase(ctx context.Context, args pipeline.ResetDomainFromPhaseArgs) (*[]string, error) {
	if actor := identity.FromContext(ctx); actor.Valid() {
		args.CreatedBy = actor.ActorID
	}
	phases, err := pipeline.ResetRegisteredDomainFromPhase(ctx, sta.module.pool, args, resetPhasesFromSpec)
	if errors.Is(err, pipeline.ErrResetValidation) {
		return nil, temporal.NewNonRetryableApplicationError(err.Error(), "InvalidArgument", err)
	}
	if err != nil {
		return nil, err
	}
	return &phases, nil
}

func resetPhasesFromSpec(raw map[string]any, target pipeline.PhaseType) ([]pipeline.PhaseValidators, error) {
	chain, err := touchless.PipelinePhaseChain(raw)
	if err != nil {
		return nil, err
	}
	start := slices.IndexFunc(chain, func(phase touchless.PhaseSuites) bool { return phase.Phase == target })
	if start < 0 {
		return nil, fmt.Errorf("pipeline declares no phase %q", target)
	}
	phases := make([]pipeline.PhaseValidators, len(chain)-start)
	for i, phase := range chain[start:] {
		part := &phases[i]
		part.Phase = phase.Phase
		for _, suite := range phase.Suites {
			workflow := createEntrypointName(suite.WorkflowName)
			part.Validators = append(part.Validators, pipeline.Validator{ScriptName: suite.ScriptName, WorkflowName: workflow, SuiteName: suite.EvidencePhaseName})
		}
	}
	return phases, nil
}

// The general-purpose Slurm enumerator skips empty elements. An operator's
// explicit selection must either resolve in full or fail before any writes.
var emptyHostlistElement = regexp.MustCompile(`(^|,|\[)\s*(,|\]|$)`)

func (m *Module) resetDomainFromPhase(ctx workflow.Context, name, nodes, phase string, allowCrossDomain bool) (map[string]any, error) {
	targetPhase := pipeline.NormalizePhaseToken(phase)
	if strings.TrimSpace(name) == "" || targetPhase == "" {
		return nil, fmt.Errorf("pipeline_name and phase are required")
	}
	if m.nodeRegistryProvider == nil || m.getHostnamesInDomainFn == nil {
		return nil, fmt.Errorf("node registry and topology providers are required")
	}
	hosts, domains, err := m.selectResetHosts(ctx, nodes, allowCrossDomain)
	if err != nil {
		return nil, err
	}
	ids, byID, err := m.resolveRequiredResetTargets(ctx, hosts)
	if err != nil {
		return nil, err
	}
	at := workflow.Now(ctx).UTC().Truncate(time.Microsecond)
	phases, err := m.resetDomainFromPhaseFn(ctx, pipeline.ResetDomainFromPhaseArgs{
		PipelineName:            name,
		Phase:                   targetPhase,
		DomainByHostname:        domains,
		DatacenterNodeIDs:       ids,
		DatacenterNodeHostnames: byID,
		CreatedBy:               resolveResetCreatedBy(ctx),
		ResetAt:                 at,
	}).Get(ctx)
	if err != nil {
		return nil, err
	}
	return map[string]any{
		"pipeline_name":   name,
		"reset_hostnames": hosts,
		"phases":          *phases,
		"reset_at":        at.Format(time.RFC3339Nano),
	}, nil
}

func (m *Module) selectResetHosts(ctx workflow.Context, nodes string, allowCrossDomain bool) ([]string, map[string]string, error) {
	if emptyHostlistElement.MatchString(nodes) {
		return nil, nil, fmt.Errorf("nodes must be a nonempty Slurm hostlist without empty elements")
	}
	seq, err := slurmutil.EnumerateNodeList(nodes)
	if err != nil {
		return nil, nil, fmt.Errorf("invalid nodes: %w", err)
	}
	// Bound expansion by known topology members so a mistyped range fails
	// on its first unknown host. Only explicit hosts become reset targets.
	var firstDomain string
	members := map[string]bool{}
	selected := map[string]string{}
	for host := range seq {
		if !members[host] {
			if firstDomain != "" && !allowCrossDomain {
				return nil, nil, fmt.Errorf("a phase reset allows only one domain, and host %q is outside domain %q", host, firstDomain)
			}
			res, domainErr := m.getHostnamesInDomainFn(ctx, getHostnamesInDomainArgs{Hostname: host, RequireDomainName: true}).Get(ctx)
			if domainErr != nil {
				return nil, nil, fmt.Errorf("resolve domain for %q: %w", host, domainErr)
			}
			if res == nil || strings.TrimSpace(res.DomainName) == "" {
				return nil, nil, fmt.Errorf("no topology domain for %q", host)
			}
			if firstDomain == "" {
				firstDomain = res.DomainName
			}
			for _, member := range res.Hostnames {
				members[member] = true
			}
			if !members[host] {
				return nil, nil, fmt.Errorf("host %q is outside its reported domain %q", host, res.DomainName)
			}
		}
		selected[host] = ""
	}
	if len(selected) == 0 {
		return nil, nil, fmt.Errorf("nodes selected no hosts")
	}
	hosts := slices.Sorted(maps.Keys(selected))
	// Some topology providers list a host in multiple domains. Verify the
	// canonical location of each selected host before writing.
	locations, err := m.NodeLocations(ctx, hosts)
	if err != nil {
		return nil, nil, err
	}
	for _, host := range hosts {
		location, ok := locations[host]
		if !ok || location.DomainName == "" {
			return nil, nil, fmt.Errorf("no topology domain for %q", host)
		}
		if !allowCrossDomain && location.DomainName != firstDomain {
			return nil, nil, fmt.Errorf("selection spans domains %q and %q (host %q), but a phase reset allows only one domain", firstDomain, location.DomainName, host)
		}
		selected[host] = location.DomainName
	}
	return hosts, selected, nil
}

func (m *Module) resolveRequiredResetTargets(ctx workflow.Context, hosts []string) ([]string, map[string]string, error) {
	ids, byID, missing, err := m.resolveResetTargets(ctx, hosts)
	if err != nil {
		return nil, nil, err
	}
	if len(missing) > 0 {
		return nil, nil, fmt.Errorf("hostnames missing from node registry: %v", missing)
	}
	if len(ids) != len(byID) {
		return nil, nil, fmt.Errorf("selected hostnames resolve to duplicate node IDs")
	}
	slices.Sort(ids)
	return ids, byID, nil
}
