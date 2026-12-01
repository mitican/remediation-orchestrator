// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package slurm

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/slurm/slurmutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	topo "github.com/dsx-ai-factory/remediation-orchestrator/sdk/topology"
)

type (
	Topology = topo.Topology
	Block    = topo.Block
)

// NewBlock forwards to topology.NewBlock; deleted with the aliases once callers migrate.
var NewBlock = topo.NewBlock

// enumeratePattern expands a slurm bracket expression into a sorted hostname slice.
func enumeratePattern(nodePattern string, size int, blockLabel string) ([]string, error) {
	it, err := slurmutil.EnumerateNodeList(nodePattern)
	if err != nil {
		return nil, fmt.Errorf("failed to enumerate node pattern %q: %w", nodePattern, err)
	}
	hostnames := slices.Collect(it)
	slices.Sort(hostnames)
	if size > 0 && len(hostnames) != size {
		slog.Warn("topology block size mismatch", "block", blockLabel, "nodePattern", nodePattern, "specifiedSize", size, "enumeratedSize", len(hostnames))
	}
	return hostnames, nil
}

// addDomainNames sets each block's DomainName via the rack naming config, if configured.
// A GetDomainName error means no match for that hostname; the next one is tried.
func (sm *Module) addDomainNames(t *Topology) {
	if !sm.rackNamingConfig.Validate() {
		return
	}
	for _, block := range t.Blocks {
		for _, hostname := range block.Hostnames() {
			if domainName, err := sm.getDomainForHostname(hostname); err == nil {
				block.DomainName = domainName
				break
			}
		}
	}
}

// ParseBlockString parses a line of `scontrol show topo` output, e.g.
// "BlockName=block001 BlockIndex=0 Nodes=nvl72011-T[01-08,10-18] BlockSize=16"
func ParseBlockString(blockString string) (*Block, error) {
	blockString = strings.TrimSpace(blockString)
	if blockString == "" {
		return nil, fmt.Errorf("empty block string")
	}

	var name, nodePattern string
	var index, size int

	for _, pair := range strings.Fields(blockString) {
		parts := strings.SplitN(pair, "=", 2)
		if len(parts) != 2 {
			return nil, fmt.Errorf("invalid key-value pair format: %s", pair)
		}
		key, value := parts[0], parts[1]
		switch key {
		case "BlockName":
			name = value
		case "BlockIndex":
			var err error
			if index, err = strconv.Atoi(value); err != nil {
				return nil, fmt.Errorf("invalid BlockIndex value '%s': %w", value, err)
			}
		case "Nodes":
			nodePattern = value
		case "BlockSize":
			var err error
			if size, err = strconv.Atoi(value); err != nil {
				return nil, fmt.Errorf("invalid BlockSize value '%s': %w", value, err)
			}
		default:
			return nil, fmt.Errorf("unknown key: %s", key)
		}
	}

	if name == "" {
		return nil, fmt.Errorf("BlockName is missing")
	}
	if nodePattern == "" {
		return nil, fmt.Errorf("NodePattern is missing")
	}
	if size < 1 {
		return nil, fmt.Errorf("BlockSize must be greater than 0")
	}

	hostnames, err := enumeratePattern(nodePattern, size, name)
	if err != nil {
		return nil, err
	}
	block := NewBlock(index, name, nodePattern, hostnames)
	block.Size = size // provider-reported size wins
	return block, nil
}

// topologyArgs names the configured topology because a bare `scontrol show
// topology` prints nothing when the cluster defines several. The name is read
// through a SideEffect so replay sees the value the original run used.
func (sm *Module) topologyArgs(ctx workflow.Context) ([]string, error) {
	args := []string{"show", "topology"}
	if workflow.GetVersion(ctx, "slurm_topology_name", workflow.DefaultVersion, 1) == workflow.DefaultVersion {
		return args, nil
	}
	var topologyName string
	if err := workflow.SideEffect(ctx, func(ctx workflow.Context) any {
		return sm.topologyName
	}).Get(&topologyName); err != nil {
		return nil, fmt.Errorf("failed to get topology_name from SideEffect: %w", err)
	}
	if topologyName != "" {
		args = append(args, topologyName)
	}
	return args, nil
}

// syncTopology syncs the topology from the slurm controller to the database.
// Scheduled in module initialization (see slurm.go).
func (sm *Module) syncTopology(ctx workflow.Context) error {
	node, err := sm.GetScontrolNode(ctx, false)
	if err != nil {
		return fmt.Errorf("failed to get scontrol node: %w", err)
	}

	topologyArgs, err := sm.topologyArgs(ctx)
	if err != nil {
		return err
	}
	scontrolResult, err := sm.callScontrol(ctx, node, scontrolRetryConfig{}, topologyArgs...)
	if err != nil {
		return fmt.Errorf("failed to execute scontrol: %w", err)
	}
	if scontrolResult.ExitCode != 0 {
		return fmt.Errorf("scontrol failed to get topology: %s", scontrolResult.Stderr)
	}

	scanner := bufio.NewScanner(strings.NewReader(scontrolResult.Stdout))
	blocks := make([]*Block, 0)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		// Aggregated blocks duplicate the leaf blocks and would make rack-level consumers process nodes twice.
		if strings.HasPrefix(line, "AggregatedBlock=") {
			continue
		}
		block, parseErr := ParseBlockString(line)
		if parseErr != nil {
			return fmt.Errorf("failed to parse block string: %w", parseErr)
		}

		blocks = append(blocks, block)
	}

	if len(blocks) == 0 {
		// Clusters with more than one topology return exit code 0 and no output for the bare command.
		workflow.GetLogger(ctx).Warn("scontrol show topology returned no blocks; set topology_name if the cluster defines more than one topology",
			"args", topologyArgs)
	}

	top := Topology{Blocks: blocks}

	_, err = sm.writeTopologyToDbFn(ctx, top).Get(ctx)
	if err != nil {
		return fmt.Errorf("failed to write topology to database: %w", err)
	}

	return nil
}

// writeTopologyToDB is a temporal activity registered in module initialization (see slurm.go).
func (sm *Module) writeTopologyToDB(ctx context.Context, top Topology) (*struct{}, error) {
	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)
	// the slurm_topology_blocks column still needs cluster_id until the schema sweep
	clusterID := sm.GetClusterID()
	tx, err := sm.sa.pool.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to begin transaction: %w", err)
	}
	defer tx.Rollback(ctx)

	_, err = tx.Exec(ctx, "DELETE FROM slurm_topology_blocks WHERE tenant_uuid = @tenant_uuid AND cluster_id = @cluster_id", pgx.NamedArgs{
		"tenant_uuid": tenantUUID,
		"cluster_id":  clusterID,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to delete topology blocks for cluster %s: %w", clusterID, err)
	}

	for _, block := range top.Blocks {
		_, err = tx.Exec(ctx, `
			INSERT INTO slurm_topology_blocks (tenant_uuid, cluster_id, index, name, pattern, size)
			VALUES (@tenant_uuid, @cluster_id, @index, @name, @pattern, @size)`, pgx.NamedArgs{
			"tenant_uuid": tenantUUID,
			"cluster_id":  clusterID,
			"index":       block.Index,
			"name":        block.Name,
			"pattern":     block.NodePattern,
			"size":        block.Size,
		})
		if err != nil {
			return nil, fmt.Errorf("failed to insert topology block %s in cluster %s: %w", block.Name, clusterID, err)
		}
	}

	// Presence-only upsert (last_seen_at); state and metadata are operator-asserted via setDomain.
	// Dedupe: multiple blocks can map to the same domain name.
	sm.addDomainNames(&top)
	seen := make(map[string]bool, len(top.Blocks))
	currentDomains := make([]string, 0, len(top.Blocks))
	for _, block := range top.Blocks {
		if name := block.DomainName; name != "" && !seen[name] {
			seen[name] = true
			currentDomains = append(currentDomains, name)
		}
	}
	if len(currentDomains) > 0 {
		_, err = tx.Exec(ctx,
			`INSERT INTO domains (tenant_uuid, cluster_id, name, last_seen_at)
			 SELECT @tenant_uuid, @cluster_id, name, now() FROM unnest(@domains::text[]) AS t(name)
			 ON CONFLICT (tenant_uuid, cluster_id, name) DO UPDATE SET last_seen_at = now()`,
			pgx.NamedArgs{
				"tenant_uuid": tenantUUID,
				"cluster_id":  clusterID,
				"domains":     currentDomains,
			})
		if err != nil {
			return nil, fmt.Errorf("failed to record topology domains for cluster %s: %w", clusterID, err)
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("failed to commit transaction: %w", err)
	}

	return &struct{}{}, nil
}

// GetTopology returns the cluster topology within a workflow.
func (sm *Module) GetTopology(ctx workflow.Context) (*Topology, error) {
	result, err := sm.getTopologyFn(ctx, getTopologyArgs{}).Get(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to get topology: %w", err)
	}
	return result.Topology, nil
}

type (
	getTopologyArgs   struct{}
	getTopologyResult struct {
		Topology *Topology
	}
)

// getTopology is the activity-signature version of GetTopologyCtx.
func (sm *Module) getTopology(ctx context.Context, _ getTopologyArgs) (*getTopologyResult, error) {
	topology, err := sm.GetTopologyCtx(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to get topology: %w", err)
	}
	return &getTopologyResult{Topology: topology}, nil
}

// GetTopologyCtx returns the cluster topology.
func (sm *Module) GetTopologyCtx(ctx context.Context) (*Topology, error) {
	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)
	// the slurm_topology_blocks column still needs cluster_id until the schema sweep
	clusterID := sm.GetClusterID()
	conn, err := sm.sa.pool.Acquire(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to acquire connection: %w", err)
	}
	defer conn.Release()

	rows, err := conn.Query(ctx, `
		SELECT index, name, pattern, size
		FROM slurm_topology_blocks
		WHERE tenant_uuid = @tenant_uuid AND cluster_id = @cluster_id`,
		pgx.NamedArgs{
			"tenant_uuid": tenantUUID,
			"cluster_id":  clusterID,
		})
	if err != nil {
		return nil, fmt.Errorf("failed to query topology blocks: %w", err)
	}
	defer rows.Close()

	blocks := make([]*Block, 0)
	for rows.Next() {
		var index, size int
		var name, nodePattern string
		if err := rows.Scan(&index, &name, &nodePattern, &size); err != nil {
			return nil, fmt.Errorf("failed to scan topology block: %w", err)
		}
		// patterns are validated at write time, so a failure here means DB corruption — fail loudly
		hostnames, err := enumeratePattern(nodePattern, size, name)
		if err != nil {
			return nil, err
		}
		b := NewBlock(index, name, nodePattern, hostnames)
		b.Size = size // provider-reported size wins
		blocks = append(blocks, b)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterating topology blocks: %w", err)
	}

	top := Topology{Blocks: blocks}
	sm.addDomainNames(&top)
	return &top, nil
}

// GetTopologyHierarchyCtx resolves the provider's block topology into explicit
// domain, rack, and node containment scopes. Nodes outside the configured
// naming pattern remain direct children of the cluster scope so management and
// provider placeholder hosts are represented without being assigned to a
// topology group.
func (sm *Module) GetTopologyHierarchyCtx(ctx context.Context) (*topo.Hierarchy, error) {
	top, err := sm.topologyForPlacement(ctx)
	if err != nil {
		return nil, err
	}
	return sm.buildTopologyHierarchy(top)
}

// topologyForPlacement returns the hostnames of the cluster's declared topology source
func (sm *Module) topologyForPlacement(ctx context.Context) (*Topology, error) {
	switch sm.topologySource {
	case "", TopologySourceSlurm:
		top, err := sm.GetTopologyCtx(ctx)
		if err != nil {
			return nil, fmt.Errorf("failed to get topology: %w", err)
		}
		return top, nil
	case TopologySourceRackNaming:
		// the synced node names are the only hostname source and the pattern alone
		// places them, so they ride in a single block
		tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)
		rows, err := sm.sa.pool.Query(ctx, `SELECT node_id FROM slurm_nodes WHERE tenant_uuid = @tenant_uuid`,
			pgx.NamedArgs{"tenant_uuid": tenantUUID})
		if err != nil {
			return nil, fmt.Errorf("failed to query slurm nodes: %w", err)
		}
		hostnames, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			return nil, fmt.Errorf("failed to read slurm nodes: %w", err)
		}
		return &Topology{Blocks: []*Block{NewBlock(0, "slurm-nodes", "", hostnames)}}, nil
	default:
		// a source this reader does not know must not read as slurm
		return nil, fmt.Errorf("topology_source %q has no reader", sm.topologySource)
	}
}

// GetNodeLocation satisfies screentest.TopologyProvider. Placement comes from
// the rack naming pattern alone, so a host that has left the Slurm topology
// resolves exactly as it did while present. Like GetDomainName this must stay
// free of I/O: touchless resolves placement from workflow code.
func (sm *Module) GetNodeLocation(_ context.Context, hostname string) (topo.NodeLocation, error) {
	return sm.getTopologyNodeLocation(hostname)
}

// GetNodeLocations satisfies screentest.TopologyProvider. It is the batch form
// of GetNodeLocation and shares its no-I/O rule
func (sm *Module) GetNodeLocations(ctx context.Context, hostnames []string) (map[string]topo.NodeLocation, error) {
	locations := make(map[string]topo.NodeLocation, len(hostnames))
	for _, hostname := range hostnames {
		location, err := sm.GetNodeLocation(ctx, hostname)
		if errors.Is(err, topo.ErrNoDomainForHostname) {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("hostname %q: %w", hostname, err)
		}
		locations[hostname] = location
	}
	return locations, nil
}

func (sm *Module) buildTopologyHierarchy(top *Topology) (*topo.Hierarchy, error) {
	if top == nil {
		return nil, fmt.Errorf("topology provider returned no topology")
	}

	locations := make([]topo.NodeLocation, 0)
	seenHostnames := make(map[string]bool)
	resolveLocations := sm.rackNamingConfig.NodeIDPattern != ""
	for _, block := range top.Blocks {
		if block == nil {
			continue
		}
		for _, hostname := range block.Hostnames() {
			if seenHostnames[hostname] {
				continue
			}
			seenHostnames[hostname] = true
			location := topo.NodeLocation{NodeName: hostname}
			if resolveLocations {
				resolved, resolveErr := sm.getTopologyNodeLocation(hostname)
				if resolveErr == nil {
					location = resolved
				} else if !errors.Is(resolveErr, errRackNamingPatternNoMatch) {
					return nil, fmt.Errorf("failed to resolve topology location for hostname %q: %w", hostname, resolveErr)
				}
			}
			locations = append(locations, location)
		}
	}

	hierarchy, err := topo.NewHierarchy(locations)
	if err != nil {
		return nil, fmt.Errorf("failed to build topology hierarchy: %w", err)
	}
	return hierarchy, nil
}

// GetHostnamesInDomain returns all hostnames that belong to the same domain as
// the given hostname. This implements the recidivism.TopologyProvider interface.
func (sm *Module) GetHostnamesInDomain(ctx context.Context, hostname string) ([]string, error) {
	top, err := sm.topologyForPlacement(ctx)
	if err != nil {
		return nil, err
	}

	// with rack naming as the source the hostname is the only membership source, whatever the domain group
	if sm.topologySource == TopologySourceRackNaming || sm.rackNamingConfig.DomainNameMatchGroup > 0 {
		return sm.getHostnamesInHierarchicalDomain(top, hostname)
	}

	block, err := top.FindBlockForHostname(hostname)
	if err != nil {
		domainName, _ := sm.getDomainForHostname(hostname)
		for _, b := range top.Blocks {
			if b.DomainName != "" && b.DomainName == domainName {
				block, err = b, nil
				break
			}
		}
	}
	if err != nil {
		return nil, fmt.Errorf("%w: failed to find block for hostname %s: %w", topo.ErrNoDomainForHostname, hostname, err)
	}

	hostnames := block.Hostnames()

	// drop slurm placeholder hostnames (e.g. "fake00033") that pad a block; real nodes match the rack-naming pattern
	if sm.rackNamingConfig.Validate() {
		hostnames = slices.DeleteFunc(hostnames, func(h string) bool {
			_, e := sm.getDomainForHostname(h)
			return e != nil
		})
	}

	return hostnames, nil
}

func (sm *Module) getHostnamesInHierarchicalDomain(top *Topology, hostname string) ([]string, error) {
	domainName, err := sm.getDomainForHostname(hostname)
	if err != nil {
		return nil, fmt.Errorf("failed to resolve domain for hostname %s: %w", hostname, err)
	}

	hostnameSet := make(map[string]bool)
	for _, block := range top.Blocks {
		// Parse each candidate because a block can span domains; parse failures also
		// exclude Slurm padding placeholders.
		for _, candidate := range block.Hostnames() {
			candidateDomain, candidateErr := sm.getDomainForHostname(candidate)
			if candidateErr == nil && candidateDomain == domainName {
				hostnameSet[candidate] = true
			}
		}
	}

	if len(hostnameSet) == 0 {
		return nil, fmt.Errorf("%w: failed to find topology blocks for domain %s", topo.ErrNoDomainForHostname, domainName)
	}

	hostnames := make([]string, 0, len(hostnameSet))
	for candidate := range hostnameSet {
		hostnames = append(hostnames, candidate)
	}
	slices.Sort(hostnames)
	return hostnames, nil
}
