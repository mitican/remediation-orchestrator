// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package moduleloader

import (
	"container/list"
	"crypto/sha256"
	"log/slog"
	"slices"
	"sync"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
)

const defaultRuntimeCacheMaxEntries = 256

type runtimeCacheKey struct {
	tenantID string
	digest   [32]byte
}

type runtimeCacheEntry struct {
	key runtimeCacheKey
	rt  *scriptrt.Runtime
}

type runtimeCache struct {
	mu         sync.Mutex
	maxEntries int
	build      func(configTOML string) (*scriptrt.Runtime, error)
	entries    map[runtimeCacheKey]*list.Element
	lru        list.List
}

func newRuntimeCache(maxEntries int, build func(configTOML string) (*scriptrt.Runtime, error)) *runtimeCache {
	return &runtimeCache{
		maxEntries: maxEntries,
		build:      build,
		entries:    make(map[runtimeCacheKey]*list.Element),
	}
}

func makeRuntimeCacheKey(tenantID, configTOML string) runtimeCacheKey {
	return runtimeCacheKey{
		tenantID: tenantID,
		digest:   sha256.Sum256([]byte(configTOML)),
	}
}

func (c *runtimeCache) get(tenantID, configTOML string) (*scriptrt.Runtime, error) {
	if c.maxEntries <= 0 {
		return c.build(configTOML)
	}

	key := makeRuntimeCacheKey(tenantID, configTOML)

	c.mu.Lock()
	if elem, ok := c.entries[key]; ok {
		c.lru.MoveToFront(elem)
		rt := elem.Value.(*runtimeCacheEntry).rt
		c.mu.Unlock()
		return rt, nil
	}
	c.mu.Unlock()

	// Build outside c.mu so concurrent workflow tasks or callers never block on
	// another tenant's TOML parse or module construction.
	rt, err := c.build(configTOML)
	if err != nil {
		return nil, err
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if existing, ok := c.entries[key]; ok {
		c.lru.MoveToFront(existing)
		return existing.Value.(*runtimeCacheEntry).rt, nil
	}
	for c.lru.Len() >= c.maxEntries {
		oldest := c.lru.Back()
		evicted := oldest.Value.(*runtimeCacheEntry)
		c.lru.Remove(oldest)
		delete(c.entries, evicted.key)
	}
	c.entries[key] = c.lru.PushFront(&runtimeCacheEntry{
		key: key,
		rt:  rt,
	})
	return rt, nil
}

// NewCachedRuntimeBuilder returns a tenant-keyed runtime builder backed by a
// bounded LRU cache of wired *scriptrt.Runtime instances keyed by
// (tenantID, sha256(configTOML)) (default capacity 256).
//
// Each cache hit returns the shared wired *scriptrt.Runtime directly so
// cross-module pointers established during LoadAll remain coherent. Two
// distinct tenantIDs never share a runtime even when their TOML is identical;
// within one tenant and config version, runtime-scoped state such as Starlark
// metrics.define_* declarations persists until LRU eviction or process restart
// (matching the default tenant's runtime sharing model, while validation
// sessions remain isolated). External placeholders ({env:}, {file:},
// {jsonfile:}, {jsonfile_as_file:}) and environment fallbacks are resolved once
// per cache miss and retained until LRU eviction or process restart, so rolling
// back to a TOML still resident in the LRU reuses its cached entry. Errors are
// never cached. Builds run outside the cache mutex and concurrent misses for
// the same key deduplicate on store.
func NewCachedRuntimeBuilder(
	logger *slog.Logger,
	tenantWorkflowExecutor *workflowexec.TenantExecutor,
	opts ...DynamicDefinitionOption,
) func(tenantID, configTOML string) (*scriptrt.Runtime, error) {
	return NewCachedRuntimeBuilderWithMaxEntries(logger, tenantWorkflowExecutor, defaultRuntimeCacheMaxEntries, opts...)
}

// NewCachedRuntimeBuilderWithMaxEntries behaves like NewCachedRuntimeBuilder
// with an explicit entry-count cap. A non-positive maxEntries disables caching
// and constructs a fresh runtime on every call. Callers with high config churn
// (such as historical replay indexers) can use a separate smaller cache so they
// never evict live tenant runtimes.
func NewCachedRuntimeBuilderWithMaxEntries(
	logger *slog.Logger,
	tenantWorkflowExecutor *workflowexec.TenantExecutor,
	maxEntries int,
	opts ...DynamicDefinitionOption,
) func(tenantID, configTOML string) (*scriptrt.Runtime, error) {
	clonedOpts := slices.Clone(opts)
	cache := newRuntimeCache(maxEntries, func(configTOML string) (*scriptrt.Runtime, error) {
		return ConstructRuntimeFromTOML(logger, configTOML, tenantWorkflowExecutor, clonedOpts...)
	})
	return cache.get
}
