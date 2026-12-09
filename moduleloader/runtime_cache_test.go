// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package moduleloader

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/neilotoole/slogt"
	"go.opentelemetry.io/otel"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules"
	_ "github.com/dsx-ai-factory/remediation-orchestrator/modules/metrics"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
)

func countingModuleSpec(name string, loads *atomic.Int64) ModuleSpecConstructor {
	return func(_ *ParsedTOMLConfig, _ ModuleInfra) modules.ModuleSpec {
		return modules.ModuleSpec{
			Name: name,
			Load: func(_ *modules.Loader) (modules.ModuleFeatures, error) {
				loads.Add(1)
				return modules.ModuleFeatures{
					Name: name,
					Module: scriptrt.ModuleFunc("counting test module", func(_ *scriptrt.Session, _ *slog.Logger) scriptrt.StarDict {
						return scriptrt.StarDict{}
					}),
				}, nil
			},
		}
	}
}

func TestRuntimeCacheHitAndDistinctConfigs(t *testing.T) {
	t.Parallel()

	logger := slogt.New(t)
	executor := workflowexec.NewTenantExecutor(workflowexec.ModeMulti)

	t.Run("internal cache invokes build once per distinct (tenantID, config)", func(t *testing.T) {
		var builds atomic.Int64
		cache := newRuntimeCache(defaultRuntimeCacheMaxEntries, func(cfg string) (*scriptrt.Runtime, error) {
			builds.Add(1)
			return scriptrt.NewRuntime(logger), nil
		})

		rt1, err := cache.get("tenant-1", `datacenter = "dc-a"`)
		if err != nil {
			t.Fatalf("first get dc-a: %v", err)
		}
		rt1Again, err := cache.get("tenant-1", `datacenter = "dc-a"`)
		if err != nil {
			t.Fatalf("second get dc-a: %v", err)
		}
		if rt1Again != rt1 {
			t.Fatalf("repeated get returned %p, want %p", rt1Again, rt1)
		}
		if got := builds.Load(); got != 1 {
			t.Fatalf("builds after cache hit = %d, want 1", got)
		}

		// Distinct tenant with byte-identical TOML must not share a runtime.
		rtOtherTenant, err := cache.get("tenant-2", `datacenter = "dc-a"`)
		if err != nil {
			t.Fatalf("get tenant-2 dc-a: %v", err)
		}
		if rtOtherTenant == rt1 {
			t.Fatalf("distinct tenant with identical TOML returned same runtime %p", rtOtherTenant)
		}
		if got := builds.Load(); got != 2 {
			t.Fatalf("builds after second tenant = %d, want 2", got)
		}

		rt2, err := cache.get("tenant-1", `datacenter = "dc-b"`)
		if err != nil {
			t.Fatalf("get dc-b: %v", err)
		}
		if rt2 == rt1 || rt2 == rtOtherTenant {
			t.Fatalf("distinct config returned same runtime pointer %p", rt2)
		}
		if got := builds.Load(); got != 3 {
			t.Fatalf("builds after distinct config = %d, want 3", got)
		}
	})

	t.Run("NewCachedRuntimeBuilder reuses wired runtime per tenant and isolates distinct tenants", func(t *testing.T) {
		var loads atomic.Int64
		builder := NewCachedRuntimeBuilder(logger, executor, WithAdditionalModuleSpec(countingModuleSpec("cache_probe", &loads)))

		rtA1, err := builder("tenant-a", `datacenter = "dc-alpha"`)
		if err != nil {
			t.Fatalf("first build tenant-a dc-alpha: %v", err)
		}
		rtA2, err := builder("tenant-a", `datacenter = "dc-alpha"`)
		if err != nil {
			t.Fatalf("second build tenant-a dc-alpha: %v", err)
		}
		if rtA1 != rtA2 {
			t.Fatalf("expected shared wired runtime on cache hit, got %p vs %p", rtA1, rtA2)
		}
		if got := loads.Load(); got != 1 {
			t.Fatalf("module loads after identical (tenant, TOML) hit = %d, want 1", got)
		}

		rtOtherTenant, err := builder("tenant-b", `datacenter = "dc-alpha"`)
		if err != nil {
			t.Fatalf("build tenant-b dc-alpha: %v", err)
		}
		if rtOtherTenant == rtA1 {
			t.Fatalf("distinct tenant returned same runtime %p", rtOtherTenant)
		}
		if got := loads.Load(); got != 2 {
			t.Fatalf("module loads after distinct tenant = %d, want 2", got)
		}

		rtB, err := builder("tenant-a", `datacenter = "dc-beta"`)
		if err != nil {
			t.Fatalf("build tenant-a dc-beta: %v", err)
		}
		if rtB == rtA1 || rtB == rtOtherTenant {
			t.Fatalf("distinct configTOML returned same runtime %p", rtB)
		}
		if got := loads.Load(); got != 3 {
			t.Fatalf("module loads after distinct TOML = %d, want 3", got)
		}
	})

	t.Run("NewCachedRuntimeBuilderWithMaxEntries enforces custom capacity and disabled mode", func(t *testing.T) {
		var loads atomic.Int64
		builder := NewCachedRuntimeBuilderWithMaxEntries(logger, executor, 1, WithAdditionalModuleSpec(countingModuleSpec("cap_probe", &loads)))

		if _, err := builder("tenant-1", `datacenter = "dc-one"`); err != nil {
			t.Fatalf("build dc-one: %v", err)
		}
		if _, err := builder("tenant-1", `datacenter = "dc-one"`); err != nil {
			t.Fatalf("hit dc-one: %v", err)
		}
		if got := loads.Load(); got != 1 {
			t.Fatalf("loads after hit = %d, want 1", got)
		}
		if _, err := builder("tenant-1", `datacenter = "dc-two"`); err != nil {
			t.Fatalf("build dc-two: %v", err)
		}
		if _, err := builder("tenant-1", `datacenter = "dc-one"`); err != nil {
			t.Fatalf("rebuild evicted dc-one: %v", err)
		}
		if got := loads.Load(); got != 3 {
			t.Fatalf("loads after capacity-1 eviction = %d, want 3", got)
		}

		var disabledLoads atomic.Int64
		disabledBuilder := NewCachedRuntimeBuilderWithMaxEntries(logger, executor, 0, WithAdditionalModuleSpec(countingModuleSpec("disabled_probe", &disabledLoads)))
		rt1, err := disabledBuilder("tenant-1", `datacenter = "dc-disabled"`)
		if err != nil {
			t.Fatalf("disabled build 1: %v", err)
		}
		rt2, err := disabledBuilder("tenant-1", `datacenter = "dc-disabled"`)
		if err != nil {
			t.Fatalf("disabled build 2: %v", err)
		}
		if rt1 == rt2 {
			t.Fatalf("maxEntries <= 0 reused runtime %p", rt1)
		}
		if got := disabledLoads.Load(); got != 2 {
			t.Fatalf("disabled builder loads = %d, want 2", got)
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

		rtA, err := cache.get("t1", "cfg-a")
		if err != nil {
			t.Fatalf("get cfg-a: %v", err)
		}
		rtB, err := cache.get("t1", "cfg-b")
		if err != nil {
			t.Fatalf("get cfg-b: %v", err)
		}
		// Touch cfg-a so cfg-b becomes least recently used.
		rtAHit, err := cache.get("t1", "cfg-a")
		if err != nil {
			t.Fatalf("hit cfg-a: %v", err)
		}
		if rtAHit != rtA {
			t.Fatalf("hit cfg-a returned %p, want %p", rtAHit, rtA)
		}

		// Inserting cfg-c must evict cfg-b while retaining cfg-a.
		rtC, err := cache.get("t1", "cfg-c")
		if err != nil {
			t.Fatalf("get cfg-c: %v", err)
		}
		if rtC == rtA || rtC == rtB {
			t.Fatalf("cfg-c reused unexpected runtime pointer %p", rtC)
		}

		rtAStill, err := cache.get("t1", "cfg-a")
		if err != nil {
			t.Fatalf("cfg-a after eviction: %v", err)
		}
		if rtAStill != rtA {
			t.Fatalf("promoted cfg-a was evicted: got %p, want %p", rtAStill, rtA)
		}

		rtBRebuilt, err := cache.get("t1", "cfg-b")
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

		if _, err := cache.get("t1", "flaky-cfg"); !errors.Is(err, sentinel) {
			t.Fatalf("first get err = %v, want %v", err, sentinel)
		}
		rt, err := cache.get("t1", "flaky-cfg")
		if err != nil {
			t.Fatalf("retry after error failed: %v", err)
		}
		if rt == nil {
			t.Fatal("retry returned nil runtime")
		}
		rtAgain, err := cache.get("t1", "flaky-cfg")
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
			rt, err := builder("t1", `datacenter = "dc-nil"`)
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
		rt1, err := cache.get("t1", "cfg")
		if err != nil {
			t.Fatalf("first get: %v", err)
		}
		rt2, err := cache.get("t1", "cfg")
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

	const waiters = 8
	logger := slogt.New(t)
	allEntered := make(chan struct{})
	release := make(chan struct{})
	var slowEntered atomic.Int64

	cache := newRuntimeCache(16, func(cfg string) (*scriptrt.Runtime, error) {
		if cfg == "slow-cfg" {
			if slowEntered.Add(1) == waiters {
				close(allEntered)
			}
			<-release
		}
		return scriptrt.NewRuntime(logger), nil
	})

	// Launch concurrent slow builds for the same key so every waiter enters
	// build before release, deterministically exercising store-time winner
	// deduplication while verifying another config builds without blocking on mu.
	results := make([]*scriptrt.Runtime, waiters)
	errs := make([]error, waiters)
	var wg sync.WaitGroup
	for i := range waiters {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			results[idx], errs[idx] = cache.get("t1", "slow-cfg")
		}(i)
	}

	select {
	case <-allEntered:
	case <-time.After(2 * time.Second):
		close(release)
		wg.Wait()
		t.Fatalf("only %d/%d concurrent misses entered build (cache mutex likely held during build)", slowEntered.Load(), waiters)
	}

	type fastResult struct {
		rt  *scriptrt.Runtime
		err error
	}
	fastCh := make(chan fastResult, 1)
	go func() {
		rt, err := cache.get("t1", "fast-cfg")
		fastCh <- fastResult{rt: rt, err: err}
	}()

	select {
	case res := <-fastCh:
		if res.err != nil {
			close(release)
			wg.Wait()
			t.Fatalf("fast-cfg errored while slow-cfg building: %v", res.err)
		}
		if res.rt == nil {
			close(release)
			wg.Wait()
			t.Fatal("fast-cfg returned nil runtime")
		}
	case <-time.After(2 * time.Second):
		close(release)
		wg.Wait()
		t.Fatal("fast-cfg blocked on cache mutex while slow-cfg was building")
	}

	close(release)
	wg.Wait()

	if got := slowEntered.Load(); got != waiters {
		t.Fatalf("concurrent slow builds entered = %d, want %d", got, waiters)
	}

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

	cached, err := cache.get("t1", "slow-cfg")
	if err != nil {
		t.Fatalf("post-race get slow-cfg: %v", err)
	}
	if cached != results[0] {
		t.Fatalf("post-race cached runtime = %p, want %p", cached, results[0])
	}
}

func collectMetrics(t *testing.T, reader *sdkmetric.ManualReader) map[string]metricdata.Metrics {
	t.Helper()

	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatalf("reader.Collect: %v", err)
	}
	out := make(map[string]metricdata.Metrics)
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			out[m.Name] = m
		}
	}
	return out
}

// Not parallel: overrides the process-global OTel MeterProvider to assert real
// metric export through a ManualReader.
func TestCachedRuntimeBuilderConcurrentSessions(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	prevMP := otel.GetMeterProvider()
	otel.SetMeterProvider(mp)
	t.Cleanup(func() {
		otel.SetMeterProvider(prevMP)
		_ = mp.Shutdown(context.Background())
	})

	logger := slogt.New(t)
	executor := workflowexec.NewTenantExecutor(workflowexec.ModeMulti)
	builder := NewCachedRuntimeBuilder(logger, executor)

	const configTOML = `datacenter = "shared-dc"`
	const sessions = 6
	start := make(chan struct{})
	errCh := make(chan error, sessions)
	var wg sync.WaitGroup

	for i := range sessions {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start

			rt, buildErr := builder("tenant-shared", configTOML)
			if buildErr != nil {
				errCh <- fmt.Errorf("session %d builder: %w", idx, buildErr)
				return
			}

			ownMetric := fmt.Sprintf("session_%d_counter", idx)
			script := &scriptrt.Script{
				Name: fmt.Sprintf("session_%d.star", idx),
				Contents: fmt.Sprintf(`
metrics.define_int_counter(%q, "session %d counter")

def record_own():
    return metrics.increment_int_counter(%q, 1, attrs={"worker": "%d"})
`, ownMetric, idx, ownMetric, idx),
			}

			sess, loadErr := rt.LoadScript(script)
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

	collected := collectMetrics(t, reader)
	for i := range sessions {
		name := fmt.Sprintf("session_%d_counter", i)
		m, ok := collected[name]
		if !ok {
			t.Fatalf("expected exported metric %q, got none", name)
		}
		sum, ok := m.Data.(metricdata.Sum[int64])
		if !ok {
			t.Fatalf("metric %q data type = %T, want Sum[int64]", name, m.Data)
		}
		if len(sum.DataPoints) != 1 || sum.DataPoints[0].Value != 1 {
			t.Fatalf("metric %q data points = %+v, want single point with value 1", name, sum.DataPoints)
		}
	}
}

// Not parallel: overrides the process-global OTel MeterProvider to assert that
// two tenants with byte-identical TOML configs get isolated runtimes whose
// Starlark metric declarations never leak across tenants.
func TestCachedRuntimeBuilderIsolatesTenantsWithIdenticalConfig(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	prevMP := otel.GetMeterProvider()
	otel.SetMeterProvider(mp)
	t.Cleanup(func() {
		otel.SetMeterProvider(prevMP)
		_ = mp.Shutdown(context.Background())
	})

	logger := slogt.New(t)
	executor := workflowexec.NewTenantExecutor(workflowexec.ModeMulti)
	builder := NewCachedRuntimeBuilder(logger, executor)

	const identicalTOML = `datacenter = "identical-dc"`

	rtA, err := builder("tenant-a", identicalTOML)
	if err != nil {
		t.Fatalf("builder tenant-a: %v", err)
	}
	scriptA := &scriptrt.Script{
		Name: "script_a.star",
		Contents: `
metrics.define_int_counter("tenant_a_only", "defined only by tenant A")
metrics.define_float_histogram("tenant_hist", "hist from A", [1.0, 5.0])
`,
	}
	if _, loadErr := rtA.LoadScript(scriptA); loadErr != nil {
		t.Fatalf("LoadScript tenant-a: %v", loadErr)
	}

	rtB, err := builder("tenant-b", identicalTOML)
	if err != nil {
		t.Fatalf("builder tenant-b: %v", err)
	}
	if rtB == rtA {
		t.Fatalf("distinct tenants with identical TOML shared runtime %p", rtB)
	}
	scriptB := &scriptrt.Script{
		Name: "script_b.star",
		Contents: `
metrics.define_float_histogram("tenant_hist", "hist from B", [10.0, 20.0])

def run():
    metrics.increment_int_counter("tenant_a_only", 1)
    metrics.record_float_histogram("tenant_hist", 7.0)
`,
	}
	sessB, err := rtB.LoadScript(scriptB)
	if err != nil {
		t.Fatalf("LoadScript tenant-b: %v", err)
	}
	runFn, err := sessB.GetGlobal("run")
	if err != nil {
		t.Fatalf("GetGlobal run: %v", err)
	}

	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		_, callErr := sessB.Execute(runFn, &scriptrt.Args{}, scriptrt.WithTemporalThreadModifier(ctx))
		return callErr
	})
	if !env.IsWorkflowCompleted() || env.GetWorkflowError() != nil {
		t.Fatalf("tenant-b workflow failed: %v", env.GetWorkflowError())
	}

	collected := collectMetrics(t, reader)
	if _, leaked := collected["tenant_a_only"]; leaked {
		t.Fatal("counter \"tenant_a_only\" declared by tenant-a leaked into tenant-b")
	}

	histMetric, ok := collected["tenant_hist"]
	if !ok {
		t.Fatal("expected \"tenant_hist\" to be exported by tenant-b")
	}
	if histMetric.Description != "hist from B" {
		t.Fatalf("tenant_hist description = %q, want %q", histMetric.Description, "hist from B")
	}
	histData, ok := histMetric.Data.(metricdata.Histogram[float64])
	if !ok {
		t.Fatalf("tenant_hist data type = %T, want Histogram[float64]", histMetric.Data)
	}
	if len(histData.DataPoints) != 1 {
		t.Fatalf("tenant_hist data points = %d, want 1", len(histData.DataPoints))
	}
	dp := histData.DataPoints[0]
	if !slices.Equal(dp.Bounds, []float64{10, 20}) {
		t.Fatalf("tenant_hist bounds = %v, want [10 20]", dp.Bounds)
	}
	if !slices.Equal(dp.BucketCounts, []uint64{1, 0, 0}) {
		t.Fatalf("tenant_hist bucket counts = %v, want [1 0 0] for value 7.0 under [10 20]", dp.BucketCounts)
	}
}
