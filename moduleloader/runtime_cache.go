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

type runtimeCacheEntry struct {
	key  [32]byte
	rt   *scriptrt.Runtime
	elem *list.Element
}

type runtimeCache struct {
	mu         sync.Mutex
	maxEntries int
	build      func(configTOML string) (*scriptrt.Runtime, error)
	entries    map[[32]byte]*runtimeCacheEntry
	lru        list.List
}

func newRuntimeCache(maxEntries int, build func(configTOML string) (*scriptrt.Runtime, error)) *runtimeCache {
	return &runtimeCache{
		maxEntries: maxEntries,
		build:      build,
		entries:    make(map[[32]byte]*runtimeCacheEntry),
	}
}

func runtimeCacheKey(configTOML string) [32]byte {
	return sha256.Sum256([]byte(configTOML))
}

func (c *runtimeCache) get(configTOML string) (*scriptrt.Runtime, error) {
	if c.maxEntries <= 0 {
		return c.build(configTOML)
	}

	key := runtimeCacheKey(configTOML)

	c.mu.Lock()
	if entry, ok := c.entries[key]; ok {
		c.lru.MoveToFront(entry.elem)
		rt := entry.rt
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
		c.lru.MoveToFront(existing.elem)
		return existing.rt, nil
	}
	for c.lru.Len() >= c.maxEntries {
		oldest := c.lru.Back()
		evicted := oldest.Value.(*runtimeCacheEntry)
		c.lru.Remove(oldest)
		delete(c.entries, evicted.key)
	}
	entry := &runtimeCacheEntry{
		key: key,
		rt:  rt,
	}
	entry.elem = c.lru.PushFront(entry)
	c.entries[key] = entry
	return rt, nil
}

// NewCachedRuntimeBuilder returns a runtime builder backed by a bounded LRU
// cache of immutable template *scriptrt.Runtime instances keyed by the SHA-256
// digest of configTOML (default capacity 256).
//
// Each call returns a shallow Runtime.Clone() that shares immutable modules,
// Starlark types, and the compiled program cache while isolating mutable
// modules (such as metrics) per call. External placeholders ({env:}, {file:},
// {jsonfile:}, {jsonfile_as_file:}) and environment fallbacks are resolved once
// on cache miss and retained until eviction or process restart, matching
// DynamicActivityDefinition and NewCachedDynamicHTTPMuxBuilder. Errors are
// never cached. Builds run outside the cache mutex and concurrent misses for
// the same config deduplicate on store.
func NewCachedRuntimeBuilder(
	logger *slog.Logger,
	tenantWorkflowExecutor *workflowexec.TenantExecutor,
	opts ...DynamicDefinitionOption,
) func(configTOML string) (*scriptrt.Runtime, error) {
	return NewCachedRuntimeBuilderWithMaxEntries(logger, tenantWorkflowExecutor, defaultRuntimeCacheMaxEntries, opts...)
}

// NewCachedRuntimeBuilderWithMaxEntries behaves like NewCachedRuntimeBuilder
// with an explicit entry-count cap. Callers with high config churn (such as
// historical replay indexers) can use a separate smaller cache so they never
// evict live tenant runtimes.
func NewCachedRuntimeBuilderWithMaxEntries(
	logger *slog.Logger,
	tenantWorkflowExecutor *workflowexec.TenantExecutor,
	maxEntries int,
	opts ...DynamicDefinitionOption,
) func(configTOML string) (*scriptrt.Runtime, error) {
	clonedOpts := slices.Clone(opts)
	cache := newRuntimeCache(maxEntries, func(configTOML string) (*scriptrt.Runtime, error) {
		return ConstructRuntimeFromTOML(logger, configTOML, tenantWorkflowExecutor, clonedOpts...)
	})
	return func(configTOML string) (*scriptrt.Runtime, error) {
		template, err := cache.get(configTOML)
		if err != nil {
			return nil, err
		}
		return template.Clone(), nil
	}
}
