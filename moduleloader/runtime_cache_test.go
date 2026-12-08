// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package moduleloader

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/neilotoole/slogt"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	_ "github.com/dsx-ai-factory/remediation-orchestrator/modules/metrics"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
)

func TestRuntimeCacheHitAndDistinctConfigs(t *testing.T) {
	t.Parallel()

	logger := slogt.New(t)
	executor := workflowexec.NewTenantExecutor(workflowexec.ModeMulti)

	t.Run("internal cache invokes build once per distinct config", func(t *testing.T) {
		var builds atomic.Int64
		cache := newRuntimeCache(defaultRuntimeCacheMaxEntries, func(cfg string) (*scriptrt.Runtime, error) {
			builds.Add(1)
			return scriptrt.NewRuntime(logger), nil
		})

		rt1, err := cache.get(`datacenter = "dc-a"`)
		if err != nil {
			t.Fatalf("first get dc-a: %v", err)
		}
		rt1Again, err := cache.get(`datacenter = "dc-a"`)
		if err != nil {
			t.Fatalf("second get dc-a: %v", err)
		}
		if rt1Again != rt1 {
			t.Fatalf("repeated get returned %p, want %p", rt1Again, rt1)
		}
		if got := builds.Load(); got != 1 {
			t.Fatalf("builds after cache hit = %d, want 1", got)
		}

		rt2, err := cache.get(`datacenter = "dc-b"`)
		if err != nil {
			t.Fatalf("get dc-b: %v", err)
		}
		if rt2 == rt1 {
			t.Fatalf("distinct config returned same runtime pointer %p", rt2)
		}
		if got := builds.Load(); got != 2 {
			t.Fatalf("builds after distinct config = %d, want 2", got)
		}
	})

	t.Run("NewCachedRuntimeBuilder reuses runtime for identical TOML", func(t *testing.T) {
		builder := NewCachedRuntimeBuilder(logger, executor)

		rtA1, err := builder(`datacenter = "dc-alpha"`)
		if err != nil {
			t.Fatalf("first build dc-alpha: %v", err)
		}
		rtA2, err := builder(`datacenter = "dc-alpha"`)
		if err != nil {
			t.Fatalf("second build dc-alpha: %v", err)
		}
		if rtA1 != rtA2 {
			t.Fatalf("identical configTOML returned distinct runtimes %p and %p", rtA1, rtA2)
		}

		rtB, err := builder(`datacenter = "dc-beta"`)
		if err != nil {
			t.Fatalf("build dc-beta: %v", err)
		}
		if rtB == rtA1 {
			t.Fatalf("distinct configTOML returned same runtime %p", rtB)
		}
	})
}

func TestRuntimeCacheLRUEvictionAndErrorsNotCached(t *testing.T) {
	t.Parallel()

	logger := slogt.New(t)

	t.Run("LRU promotes hits and evicts oldest entry", func(t *testing.T) {
		var builds atomic.Int64
		cache := newRuntimeCache(2, func(cfg string) (*scriptrt.Runtime, error) {
			builds.Add(1)
			return scriptrt.NewRuntime(logger), nil
		})

		rtA, err := cache.get("cfg-a")
		if err != nil {
			t.Fatalf("get cfg-a: %v", err)
		}
		rtB, err := cache.get("cfg-b")
		if err != nil {
			t.Fatalf("get cfg-b: %v", err)
		}
		// Touch cfg-a so cfg-b becomes least recently used.
		rtAHit, err := cache.get("cfg-a")
		if err != nil {
			t.Fatalf("hit cfg-a: %v", err)
		}
		if rtAHit != rtA {
			t.Fatalf("hit cfg-a returned %p, want %p", rtAHit, rtA)
		}

		// Inserting cfg-c must evict cfg-b while retaining cfg-a.
		rtC, err := cache.get("cfg-c")
		if err != nil {
			t.Fatalf("get cfg-c: %v", err)
		}
		if rtC == rtA || rtC == rtB {
			t.Fatalf("cfg-c reused unexpected runtime pointer %p", rtC)
		}

		rtAStill, err := cache.get("cfg-a")
		if err != nil {
			t.Fatalf("cfg-a after eviction: %v", err)
		}
		if rtAStill != rtA {
			t.Fatalf("promoted cfg-a was evicted: got %p, want %p", rtAStill, rtA)
		}

		rtBRebuilt, err := cache.get("cfg-b")
		if err != nil {
			t.Fatalf("cfg-b after eviction: %v", err)
		}
		if rtBRebuilt == rtB {
			t.Fatalf("cfg-b was not evicted: still %p", rtBRebuilt)
		}
		if got := builds.Load(); got != 4 {
			t.Fatalf("total builds = %d, want 4", got)
		}
	})

	t.Run("errors are never cached", func(t *testing.T) {
		var attempt atomic.Int64
		sentinel := errors.New("transient build error")
		cache := newRuntimeCache(4, func(cfg string) (*scriptrt.Runtime, error) {
			if attempt.Add(1) == 1 {
				return nil, sentinel
			}
			return scriptrt.NewRuntime(logger), nil
		})

		if _, err := cache.get("flaky-cfg"); !errors.Is(err, sentinel) {
			t.Fatalf("first get err = %v, want %v", err, sentinel)
		}
		rt, err := cache.get("flaky-cfg")
		if err != nil {
			t.Fatalf("retry after error failed: %v", err)
		}
		if rt == nil {
			t.Fatal("retry returned nil runtime")
		}
		rtAgain, err := cache.get("flaky-cfg")
		if err != nil {
			t.Fatalf("cached get after recovery: %v", err)
		}
		if rtAgain != rt {
			t.Fatalf("post-recovery hit returned %p, want %p", rtAgain, rt)
		}
		if got := attempt.Load(); got != 2 {
			t.Fatalf("attempts = %d, want 2", got)
		}
	})

	t.Run("nil tenantWorkflowExecutor returns error without caching", func(t *testing.T) {
		builder := NewCachedRuntimeBuilder(logger, nil)
		for i := range 2 {
			rt, err := builder(`datacenter = "dc-nil"`)
			if err == nil {
				t.Fatalf("call %d succeeded with runtime %p, want error for nil executor", i, rt)
			}
		}
	})

	t.Run("non-positive maxEntries disables caching without panic", func(t *testing.T) {
		var builds atomic.Int64
		cache := newRuntimeCache(0, func(cfg string) (*scriptrt.Runtime, error) {
			builds.Add(1)
			return scriptrt.NewRuntime(logger), nil
		})
		rt1, err := cache.get("cfg")
		if err != nil {
			t.Fatalf("first get: %v", err)
		}
		rt2, err := cache.get("cfg")
		if err != nil {
			t.Fatalf("second get: %v", err)
		}
		if rt1 == rt2 {
			t.Fatalf("disabled cache reused runtime %p", rt1)
		}
		if got := builds.Load(); got != 2 {
			t.Fatalf("builds = %d, want 2", got)
		}
	})
}

func TestRuntimeCacheConcurrentMissDedup(t *testing.T) {
	t.Parallel()

	logger := slogt.New(t)
	started := make(chan struct{})
	release := make(chan struct{})
	var slowStarted atomic.Bool

	cache := newRuntimeCache(16, func(cfg string) (*scriptrt.Runtime, error) {
		if cfg == "slow-cfg" {
			if slowStarted.CompareAndSwap(false, true) {
				close(started)
			}
			<-release
		}
		return scriptrt.NewRuntime(logger), nil
	})

	// Launch one slow build and verify another config builds without blocking on
	// the cache mutex (lock-free build outside mu).
	const waiters = 8
	results := make([]*scriptrt.Runtime, waiters)
	errs := make([]error, waiters)
	var wg sync.WaitGroup
	for i := range waiters {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			results[idx], errs[idx] = cache.get("slow-cfg")
		}(i)
	}

	<-started

	fastRT, fastErr := cache.get("fast-cfg")
	if fastErr != nil {
		close(release)
		t.Fatalf("fast-cfg blocked or errored while slow-cfg building: %v", fastErr)
	}
	if fastRT == nil {
		close(release)
		t.Fatal("fast-cfg returned nil runtime")
	}

	close(release)
	wg.Wait()

	for i := range waiters {
		if errs[i] != nil {
			t.Fatalf("waiter %d failed: %v", i, errs[i])
		}
		if results[i] == nil {
			t.Fatalf("waiter %d got nil runtime", i)
		}
		if results[i] != results[0] {
			t.Fatalf("waiter %d got %p, want deduplicated winner %p", i, results[i], results[0])
		}
	}

	cached, err := cache.get("slow-cfg")
	if err != nil {
		t.Fatalf("post-race get slow-cfg: %v", err)
	}
	if cached != results[0] {
		t.Fatalf("post-race cached runtime = %p, want %p", cached, results[0])
	}
}

func TestCachedRuntimeBuilderConcurrentSessions(t *testing.T) {
	t.Parallel()

	logger := slogt.New(t)
	executor := workflowexec.NewTenantExecutor(workflowexec.ModeMulti)
	builder := NewCachedRuntimeBuilder(logger, executor)

	const configTOML = `datacenter = "shared-dc"`
	rt1, err := builder(configTOML)
	if err != nil {
		t.Fatalf("first builder call: %v", err)
	}
	rt2, err := builder(configTOML)
	if err != nil {
		t.Fatalf("second builder call: %v", err)
	}
	if rt1 != rt2 {
		t.Fatalf("builder returned distinct runtimes %p and %p for identical config", rt1, rt2)
	}

	const sessions = 6
	start := make(chan struct{})
	errCh := make(chan error, sessions)
	var wg sync.WaitGroup

	for i := range sessions {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start

			ownMetric := fmt.Sprintf("session_%d_counter", idx)
			script := &scriptrt.Script{
				Name: fmt.Sprintf("session_%d.star", idx),
				Contents: fmt.Sprintf(`
metrics.define_int_counter(%q, "session %d counter")

def record_own():
    return metrics.increment_int_counter(%q, 1, attrs={"worker": "%d"})
`, ownMetric, idx, ownMetric, idx),
			}

			sess, loadErr := rt1.LoadScript(script)
			if loadErr != nil {
				errCh <- fmt.Errorf("session %d LoadScript: %w", idx, loadErr)
				return
			}

			ownFn, fnErr := sess.GetGlobal("record_own")
			if fnErr != nil {
				errCh <- fmt.Errorf("session %d GetGlobal record_own: %w", idx, fnErr)
				return
			}
			var suite testsuite.WorkflowTestSuite
			env := suite.NewTestWorkflowEnvironment()
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				_, callErr := sess.Execute(ownFn, &scriptrt.Args{}, scriptrt.WithTemporalThreadModifier(ctx))
				return callErr
			})
			if !env.IsWorkflowCompleted() || env.GetWorkflowError() != nil {
				errCh <- fmt.Errorf("session %d own metric failed: %v", idx, env.GetWorkflowError())
				return
			}
		}(i)
	}

	close(start)
	wg.Wait()
	close(errCh)

	for runErr := range errCh {
		t.Error(runErr)
	}
}
