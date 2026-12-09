// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package replserver

import (
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

// RuntimeBuilder returns a per-tenant *scriptrt.Runtime for a TOML config
// string. Called from within the REPL workflow when a non-default tenant
// session starts.
type RuntimeBuilder func(configTOML string) (*scriptrt.Runtime, error)

// TenantRuntimeBuilder returns a per-tenant *scriptrt.Runtime for a tenant's
// TOML config. Implementations may cache and reuse the wired runtime per
// (tenantID, configTOML) across sessions of the same tenant and config version.
type TenantRuntimeBuilder func(tenantID, configTOML string) (*scriptrt.Runtime, error)

// REPLRunnerOption configures optional REPLRunner dependencies.
type REPLRunnerOption func(*REPLRunner)

// WithTenantRuntimeBuilder configures a tenant-keyed runtime builder
// (typically backed by a bounded LRU cache) for non-default-tenant REPL
// sessions.
func WithTenantRuntimeBuilder(builder TenantRuntimeBuilder) REPLRunnerOption {
	return func(rr *REPLRunner) {
		rr.tenantRuntimeBuilder = builder
	}
}

// REPLRunner holds dependencies needed to run REPL workflows.
// Follows the same pattern as scriptworkflow.WorkflowRunner.
type REPLRunner struct {
	Runtime *scriptrt.Runtime
	Worker  worker.Worker

	// AnalysisFunctionHook and AnalysisFunctionReturnHook, when non-nil, are injected
	// into every cell execution thread. During replay they capture function call/return
	// events into the shared AnalysisLog, giving the REPL cell timeline the same
	// function-level rows the main script timeline gets via GetScriptWorkflowDefinition.
	// In production these are nil and have no effect.
	AnalysisFunctionHook       scriptrt.FunctionHook
	AnalysisFunctionReturnHook scriptrt.FunctionReturnHook

	runtimeBuilder              RuntimeBuilder
	tenantRuntimeBuilder        TenantRuntimeBuilder
	resolveTransitiveLoadDepsFn temporalutil.ExecuteActivityFunc[resolveTransitiveLoadDepsArgs, resolveTransitiveLoadDepsResult]
	insertREPLSessionFn         temporalutil.ExecuteActivityFunc[insertREPLSessionArgs, insertREPLSessionResult]
	updateREPLSessionStatusFn   temporalutil.ExecuteActivityFunc[updateREPLSessionStatusArgs, updateREPLSessionStatusResult]
}

// NewREPLRunner creates and initializes a new REPLRunner.
// runtimeBuilder is optional; when provided, non-default-tenant sessions get a
// per-tenant runtime instead of the global one.
func NewREPLRunner(rt *scriptrt.Runtime, w worker.Worker, st store.Store, rb RuntimeBuilder, opts ...REPLRunnerOption) *REPLRunner {
	ra := &replActivities{store: st}

	rr := &REPLRunner{
		Runtime:        rt,
		Worker:         w,
		runtimeBuilder: rb,
		resolveTransitiveLoadDepsFn: temporalutil.RegisterActivity(
			w, "replserver", "resolve_transitive_load_deps",
			ra.resolveTransitiveLoadDeps, temporalutil.DefaultFastTimeout),
		insertREPLSessionFn: temporalutil.RegisterActivity(
			w, "replserver", "insert_repl_session",
			ra.insertREPLSession, temporalutil.DefaultFastTimeout),
		updateREPLSessionStatusFn: temporalutil.RegisterActivity(
			w, "replserver", "update_repl_session_status",
			ra.updateREPLSessionStatus, temporalutil.DefaultFastTimeout),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(rr)
		}
	}
	return rr
}
