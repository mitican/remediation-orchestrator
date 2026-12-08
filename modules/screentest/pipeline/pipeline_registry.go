// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package pipeline

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/testnames"
)

// EncodeSpec encodes a spec dict the way the pipeline registry records it.
// Map keys marshal sorted, so one dict has one encoding however the script
// built it. The dict is encoded before any parsing, so a recorded spec is the
// script's own whatever the parser does
func EncodeSpec(raw map[string]any) ([]byte, error) {
	encoded, err := json.Marshal(raw)
	if err != nil {
		return nil, fmt.Errorf("pipeline spec is not plain data: %w", err)
	}
	return encoded, nil
}

// RegisterPipelineArgs is one tick's pipeline as the registry records it.
// Name is also the run-selection tag every run the pipeline launches carries.
// Spec comes from EncodeSpec in workflow code, so the activity stores the
// script's bytes rather than a re-encoding of a decoded dict
type RegisterPipelineArgs struct {
	Scope    PipelineScope
	ScriptID uuid.UUID
	Name     string
	Spec     []byte
}

// PipelineNameTakenError refuses a pipeline a name another pipeline holds:
// pages select a pipeline by its name, and evidence reads select its runs by
// it, so a shared name would mix two pipelines' evidence
type PipelineNameTakenError struct {
	Name   string
	Scope  PipelineScope
	Holder PipelineScope
}

func (e *PipelineNameTakenError) Error() string {
	return fmt.Sprintf("pipeline %s/%s: pipeline name %q is already registered by %s/%s; rename one",
		e.Scope.ScriptName, e.Scope.EntrypointName, e.Name, e.Holder.ScriptName, e.Holder.EntrypointName)
}

// pgUniqueViolation is Postgres's error code (SQLSTATE) for a write that a unique index refused
const pgUniqueViolation = "23505"

// RegisterPipeline records a pipeline and the spec it ticks with in one
// transaction. Re-registering an unchanged pipeline writes nothing, and a
// spec row is written once per script version
func RegisterPipeline(ctx context.Context, db txBeginner, args RegisterPipelineArgs) error {
	tenantUUID, err := resolveTenantFromContext(ctx)
	if err != nil {
		return fmt.Errorf("register pipeline: %w", err)
	}
	if err = args.Scope.Validate(); err != nil {
		return fmt.Errorf("register pipeline: %w", err)
	}
	if args.ScriptID == uuid.Nil {
		return fmt.Errorf("register pipeline %s/%s: no script id", args.Scope.ScriptName, args.Scope.EntrypointName)
	}
	if args.Name == "" {
		return fmt.Errorf("register pipeline %s/%s: no name", args.Scope.ScriptName, args.Scope.EntrypointName)
	}
	err = registerPipelineTx(ctx, db, tenantUUID, args)
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != pgUniqueViolation || pgErr.ConstraintName != "uq_screentest_pipelines_name" {
		return err
	}
	// the violation aborted the transaction, which has rolled back by now, so
	// the holder is read on its own
	rows, holderErr := db.Query(ctx, `
		SELECT script_name, entrypoint_name FROM screentest_pipelines
		WHERE tenant_uuid = @tenant_uuid AND name = @name`,
		pgx.NamedArgs{"tenant_uuid": tenantUUID, "name": args.Name})
	var holder PipelineScope
	if holderErr == nil {
		holder, holderErr = pgx.CollectExactlyOneRow(rows, pgx.RowToStructByPos[PipelineScope])
	}
	if holderErr != nil {
		// the holder renamed away in between, or the read failed: either
		// way a retry registers or names the holder
		return fmt.Errorf("register pipeline %s/%s: name %q was taken; read its holder: %w",
			args.Scope.ScriptName, args.Scope.EntrypointName, args.Name, holderErr)
	}
	return &PipelineNameTakenError{Name: args.Name, Scope: args.Scope, Holder: holder}
}

func registerPipelineTx(ctx context.Context, db txBeginner, tenantUUID uuid.UUID, args RegisterPipelineArgs) error {
	tx, err := db.Begin(ctx)
	if err != nil {
		return fmt.Errorf("register pipeline %s/%s: begin: %w", args.Scope.ScriptName, args.Scope.EntrypointName, err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if _, err = tx.Exec(ctx, `
		INSERT INTO screentest_pipelines (tenant_uuid, script_name, entrypoint_name, name)
		VALUES (@tenant_uuid, @script_name, @entrypoint_name, @name)
		ON CONFLICT (tenant_uuid, script_name, entrypoint_name) DO UPDATE
		SET name = EXCLUDED.name,
		    updated_at = NOW()
		WHERE screentest_pipelines.name IS DISTINCT FROM EXCLUDED.name`,
		pgx.NamedArgs{
			"tenant_uuid":     tenantUUID,
			"script_name":     args.Scope.ScriptName,
			"entrypoint_name": args.Scope.EntrypointName,
			"name":            args.Name,
		}); err != nil {
		return fmt.Errorf("register pipeline %s/%s: %w", args.Scope.ScriptName, args.Scope.EntrypointName, err)
	}
	// the digest names the exact bytes stored beside it
	sum := sha256.Sum256(args.Spec)
	digest := hex.EncodeToString(sum[:])
	if _, err = tx.Exec(ctx, `
		INSERT INTO screentest_pipeline_specs (tenant_uuid, script_id, script_name, entrypoint_name, spec_digest, spec)
		VALUES (@tenant_uuid, @script_id, @script_name, @entrypoint_name, @digest, @spec::jsonb)
		ON CONFLICT DO NOTHING`,
		pgx.NamedArgs{
			"tenant_uuid":     tenantUUID,
			"script_id":       args.ScriptID,
			"script_name":     args.Scope.ScriptName,
			"entrypoint_name": args.Scope.EntrypointName,
			"digest":          digest,
			"spec":            string(args.Spec),
		}); err != nil {
		return fmt.Errorf("record pipeline %s/%s spec %s: %w", args.Scope.ScriptName, args.Scope.EntrypointName, digest, err)
	}
	if err = tx.Commit(ctx); err != nil {
		return fmt.Errorf("register pipeline %s/%s: commit: %w", args.Scope.ScriptName, args.Scope.EntrypointName, err)
	}
	return nil
}

// requireRegisteredPipeline refuses a scope no tick has registered and
// returns its spec phases, so a writer reads the spec once, before its write.
// classify marks only the refusal as the caller's mistake: a failed read is
// left unclassified so a retry can still succeed
func requireRegisteredPipeline(ctx context.Context, db pgConn, tenantUUID uuid.UUID, scope PipelineScope, classify func(error) error) ([]SpecPhase, error) {
	registered, err := specPhases(ctx, db, tenantUUID, scope)
	if err != nil {
		return nil, err
	}
	if registered == nil {
		return nil, classify(fmt.Errorf("unregistered pipeline scope %s/%s; no tick of it has registered its pipeline", scope.ScriptName, scope.EntrypointName))
	}
	return registered, nil
}

// PipelineRegistration is a pipeline as the registry lists it. Name is the
// label pages show and the tag its runs carry
type PipelineRegistration struct {
	Name  string
	Scope PipelineScope
}

// ListPipelineRegistrations lists the tenant's registered pipelines by name,
// so pages offer them in one order on every request
func ListPipelineRegistrations(ctx context.Context, db pgConn) ([]PipelineRegistration, error) {
	tenantUUID, err := resolveTenantFromContext(ctx)
	if err != nil {
		return nil, fmt.Errorf("list registered pipelines: %w", err)
	}
	rows, err := db.Query(ctx, `
		SELECT name, script_name, entrypoint_name FROM screentest_pipelines
		WHERE tenant_uuid = @tenant_uuid
		ORDER BY name`,
		pgx.NamedArgs{"tenant_uuid": tenantUUID})
	if err != nil {
		return nil, fmt.Errorf("list registered pipelines: %w", err)
	}
	registrations, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (PipelineRegistration, error) {
		var r PipelineRegistration
		return r, row.Scan(&r.Name, &r.Scope.ScriptName, &r.Scope.EntrypointName)
	})
	if err != nil {
		return nil, fmt.Errorf("list registered pipelines: %w", err)
	}
	return registrations, nil
}

// RegisteredSpecPhases is scope's phases as the store validates against
// them, so a page offers exactly the phases a write accepts. An unregistered
// scope reads as nil
func RegisteredSpecPhases(ctx context.Context, db pgConn, scope PipelineScope) ([]SpecPhase, error) {
	tenantUUID, err := resolveTenantFromContext(ctx)
	if err != nil {
		return nil, fmt.Errorf("read pipeline %s/%s spec: %w", scope.ScriptName, scope.EntrypointName, err)
	}
	return specPhases(ctx, db, tenantUUID, scope)
}

// SpecPhase is a registered spec's phase as far as the store reads it
type SpecPhase struct {
	Name PhaseType
	// ScopeLevel is the level an override on this phase is filed at
	ScopeLevel ScopeLevel
	// TestKind is the workflow of the one suite the phase runs, in the form
	// history records it, so a results page files a run under the phase that
	// ran it
	TestKind string
	// Dispatch marks a dispatch suite. Its runs record Name as their phase
	// name, so dispatch phases sharing a validator read apart; any other
	// suite's runs record none
	//
	// TODO: delete once every pipeline is dispatch and no page reads a run
	// recorded without a phase name; every run is then keyed by its phase
	Dispatch bool
}

// specPhases reads scope's phases from the spec the tenant's active script
// ticks with, so a spec change reaches the store with the release that ships
// it. A script that has not ticked since its activation has no row yet, so
// the newest recorded spec answers until it does. A scope no tick has registered
// has no spec and reads as nil
func specPhases(ctx context.Context, db pgConn, tenantUUID uuid.UUID, scope PipelineScope) ([]SpecPhase, error) {
	rows, err := db.Query(ctx, `
		SELECT spec.spec
		FROM screentest_pipeline_specs spec
		LEFT JOIN tenant_visible_scripts active
		  ON active.tenant_uuid = spec.tenant_uuid AND active.name = spec.script_name AND active.id = spec.script_id
		WHERE spec.tenant_uuid = @tenant_uuid
		  AND spec.script_name = @script_name
		  AND spec.entrypoint_name = @entrypoint_name
		ORDER BY active.id IS NOT NULL DESC, spec.created_at DESC, spec.spec_digest
		LIMIT 1`,
		pgx.NamedArgs{"tenant_uuid": tenantUUID, "script_name": scope.ScriptName, "entrypoint_name": scope.EntrypointName})
	var raw []byte
	if err == nil {
		raw, err = pgx.CollectExactlyOneRow(rows, pgx.RowTo[[]byte])
	}
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read pipeline %s/%s spec: %w", scope.ScriptName, scope.EntrypointName, err)
	}
	phases, err := DecodeSpecPhases(raw)
	if err != nil {
		return nil, fmt.Errorf("decode pipeline %s/%s spec: %w", scope.ScriptName, scope.EntrypointName, err)
	}
	return phases, nil
}

// DecodeSpecPhases reads the phases out of a spec as EncodeSpec recorded it.
// The store cannot import the spec's parser, so this reads only the keys it
// needs, the way the parser reads them. A phase whose suite it cannot resolve
// is an error rather than a phase with no runs, since every page would then
// file that phase's runs nowhere without saying why
func DecodeSpecPhases(encoded []byte) ([]SpecPhase, error) {
	var spec struct {
		Suites map[string]struct {
			WorkflowName string          `json:"workflow_name"`
			Invocations  json.RawMessage `json:"invocations"`
		} `json:"suites"`
		Phases []struct {
			Name     string `json:"name"`
			Grouping struct {
				Unit string `json:"unit"`
			} `json:"grouping"`
			Suite  json.RawMessage `json:"suite"`
			Suites json.RawMessage `json:"suites"`
		} `json:"phases"`
	}
	if err := json.Unmarshal(encoded, &spec); err != nil {
		return nil, err
	}
	// the parser matches suite keys and the phases' references to them
	// trimmed and case-insensitively, the way it reads phase names
	suites := make(map[PhaseType]SpecPhase, len(spec.Suites))
	for key, suite := range spec.Suites {
		normalized := NormalizePhaseToken(key)
		if normalized == "" {
			return nil, errors.New("spec declares a suite with an empty name")
		}
		if _, ok := suites[normalized]; ok {
			return nil, fmt.Errorf("spec declares suite %q twice", normalized)
		}
		workflow := strings.TrimSpace(suite.WorkflowName)
		if workflow == "" {
			return nil, fmt.Errorf("suite %q carries a test without workflow_name", normalized)
		}
		dispatch, err := suiteDispatches(suite.Invocations)
		if err != nil {
			return nil, fmt.Errorf("suite %q %w", normalized, err)
		}
		suites[normalized] = SpecPhase{TestKind: testnames.NormalizeTestWorkflowName(workflow), Dispatch: dispatch}
	}
	phases := make([]SpecPhase, 0, len(spec.Phases))
	for _, raw := range spec.Phases {
		name := NormalizePhaseToken(raw.Name)
		if !name.Valid() || name == PhaseNone {
			return nil, fmt.Errorf("phase name %q must use only letters, digits and '_', and not be %s", name, PhaseNone)
		}
		reference, err := phaseSuiteReference(raw.Suite, raw.Suites)
		if err != nil {
			return nil, fmt.Errorf("phase %s %w", name, err)
		}
		phase, ok := suites[NormalizePhaseToken(reference)]
		if !ok {
			return nil, fmt.Errorf("phase %s names suite %q, which the spec does not declare", name, reference)
		}
		phase.Name = name
		// an override files at the rack for a rack-grouped phase, else at the domain, the parser's default when the unit is absent
		phase.ScopeLevel = ScopeLevelDomain
		if ScopeLevel(raw.Grouping.Unit) == ScopeLevelRack {
			phase.ScopeLevel = ScopeLevelRack
		}
		phases = append(phases, phase)
	}
	return phases, nil
}

// suiteDispatches reports whether a suite declares invocations, which make it
// a dispatch suite. Like the parser, it refuses an empty list, which would
// otherwise read as a plain suite whose runs record no phase name
func suiteDispatches(invocations json.RawMessage) (bool, error) {
	if invocations == nil {
		return false, nil
	}
	var entries []json.RawMessage
	if err := json.Unmarshal(invocations, &entries); err != nil {
		return false, fmt.Errorf("invocations: %w", err)
	}
	if len(entries) == 0 {
		return false, errors.New("declares an empty invocations list")
	}
	return true, nil
}

// phaseSuiteReference is the one suite a phase names, from suite or from the
// older one-element suites list, as the parser reads it
//
// TODO: delete the suites form here together with the parser's, once no
// deployed or registered spec uses it
func phaseSuiteReference(suite, suites json.RawMessage) (string, error) {
	var reference string
	switch {
	case suite != nil && suites != nil:
		return "", errors.New("declares both suite and suites")
	case suite != nil:
		if err := json.Unmarshal(suite, &reference); err != nil {
			return "", fmt.Errorf("suite: %w", err)
		}
	case suites != nil:
		var references []string
		if err := json.Unmarshal(suites, &references); err != nil {
			return "", fmt.Errorf("suites: %w", err)
		}
		if len(references) > 1 {
			return "", fmt.Errorf("declares %d suites %v; a phase runs exactly one suite", len(references), references)
		}
		if len(references) == 1 {
			reference = references[0]
		}
	}
	if reference = strings.TrimSpace(reference); reference == "" {
		return "", errors.New("names no suite")
	}
	return reference, nil
}

// specPhaseLevel is phase's scope level in scope's spec; the error names the
// spec's phases so a misspelled phase is diagnosable from the message alone
func specPhaseLevel(scope PipelineScope, phases []SpecPhase, phase PhaseType) (ScopeLevel, error) {
	known := make([]string, 0, len(phases))
	for _, registered := range phases {
		if registered.Name == phase {
			return registered.ScopeLevel, nil
		}
		known = append(known, string(registered.Name))
	}
	return "", fmt.Errorf("phase %q is not in pipeline %s/%s's spec; its phases: %s",
		phase, scope.ScriptName, scope.EntrypointName, strings.Join(known, ", "))
}
