// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package screentest

import (
	"context"
	"errors"
	"fmt"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/topology"
)

// mockTopologyProvider is a test implementation of TopologyProvider
type mockTopologyProvider struct {
	topology       *topology.Topology
	hierarchy      *topology.Hierarchy
	hierarchyCalls int
	shouldError    bool
	errorMessage   string
	// Set domainNameNotConfigured = true to exercise the
	// ErrRackNamingNotConfigured path; leave domainNameByHost nil.
	domainNameByHost        map[string]string
	domainNameNotConfigured bool
	// domainNameErr simulates a provider that failed to answer; unlike a
	// miss it does not wrap ErrNoDomainForHostname.
	domainNameErr error
	// rackNameByHost supplies GetNodeLocation's rack for hosts that resolve
	// through domainNameByHost; hosts absent here place directly in their
	// domain, as a provider without a rack tier would.
	rackNameByHost map[string]string
}

func (m *mockTopologyProvider) GetTopologyCtx(ctx context.Context) (*topology.Topology, error) {
	if m.shouldError {
		return nil, fmt.Errorf("%s", m.errorMessage)
	}
	return m.topology, nil
}

func (m *mockTopologyProvider) GetTopologyHierarchyCtx(ctx context.Context) (*topology.Hierarchy, error) {
	m.hierarchyCalls++
	if m.shouldError {
		return nil, fmt.Errorf("%s", m.errorMessage)
	}
	if m.hierarchy != nil {
		return m.hierarchy, nil
	}
	if m.topology == nil {
		return nil, fmt.Errorf("mockTopologyProvider: no topology configured")
	}

	locations := make([]topology.NodeLocation, 0)
	for _, block := range m.topology.Blocks {
		if block == nil {
			continue
		}
		for _, hostname := range block.Hostnames() {
			location := topology.NodeLocation{NodeName: hostname}
			if block.DomainName != "" {
				location.DomainName = block.DomainName
				location.RackName = block.DomainName
			}
			locations = append(locations, location)
		}
	}
	return topology.NewHierarchy(locations)
}

func (m *mockTopologyProvider) GetDomainName(ctx context.Context, hostname string) (string, error) {
	if m.domainNameErr != nil {
		return "", m.domainNameErr
	}
	if m.domainNameNotConfigured {
		return "", fmt.Errorf("%w; set [modules.slurm.rack_naming_pattern] in config", topology.ErrRackNamingNotConfigured)
	}
	if d, ok := m.domainNameByHost[hostname]; ok {
		return d, nil
	}
	return "", fmt.Errorf("%w: hostname %q does not match rack naming pattern", topology.ErrNoDomainForHostname, hostname)
}

func (m *mockTopologyProvider) GetNodeLocation(ctx context.Context, hostname string) (topology.NodeLocation, error) {
	domainName, err := m.GetDomainName(ctx, hostname)
	if err != nil {
		return topology.NodeLocation{}, err
	}
	return topology.NodeLocation{NodeName: hostname, DomainName: domainName, RackName: m.rackNameByHost[hostname]}, nil
}

func (m *mockTopologyProvider) GetNodeLocations(ctx context.Context, hostnames []string) (map[string]topology.NodeLocation, error) {
	locations := make(map[string]topology.NodeLocation, len(hostnames))
	for _, hostname := range hostnames {
		location, err := m.GetNodeLocation(ctx, hostname)
		if errors.Is(err, topology.ErrNoDomainForHostname) {
			continue
		}
		if err != nil {
			return nil, err
		}
		locations[hostname] = location
	}
	return locations, nil
}

func (m *mockTopologyProvider) GetHostnamesInDomain(ctx context.Context, hostname string) ([]string, error) {
	topo, err := m.GetTopologyCtx(ctx)
	if err != nil {
		return nil, err
	}
	if topo == nil {
		return nil, fmt.Errorf("mockTopologyProvider: no topology configured")
	}
	block, err := topo.FindBlockForHostname(hostname)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", topology.ErrNoDomainForHostname, err)
	}
	return block.Hostnames(), nil
}
