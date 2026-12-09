// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package pipeline

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/testnames"
)

// ErrPipelineSpecShape marks an incompatible registration for an existing pipeline.
var ErrPipelineSpecShape = errors.New("pipeline spec shape changed")

// SuiteWorkflow identifies a suite's workflow and the phase name stored on its evidence.
type SuiteWorkflow struct {
	Name               string
	ScriptName         string
	WorkflowName       string
	ValidatorPhaseName string
}

// PhaseSuites lists the workflows a phase runs in suite declaration order.
type PhaseSuites struct {
	Phase  PhaseType
	Suites []SuiteWorkflow
}

// PhaseValidators returns the evidence identities shared by registration checks and phase resets.
func (p PhaseSuites) PhaseValidators() PhaseValidators {
	part := PhaseValidators{Phase: p.Phase, Validators: make([]Validator, 0, len(p.Suites))}
	for _, suite := range p.Suites {
		part.Validators = append(part.Validators, Validator{
			ScriptName:   suite.ScriptName,
			WorkflowName: testnames.NormalizeTestWorkflowName(suite.WorkflowName),
			PhaseName:    suite.ValidatorPhaseName,
		})
	}
	return part
}

// ValidatorPhaseName is empty for plain workflows. Dispatch workflows scope their evidence to the pipeline phase.
func ValidatorPhaseName(phase PhaseType, dispatch bool) string {
	if dispatch {
		return string(phase)
	}
	return ""
}

// PhaseShape describes the passing edge and the suites a phase runs, in declaration order.
type PhaseShape struct {
	PhaseSuites
	next PhaseType
}

// DecodeSpecShape projects the passing edges and resolved suites from a stored spec.
// Other settings may vary across schedules and do not affect reset cutoffs.
func DecodeSpecShape(encoded []byte) (map[PhaseType]PhaseShape, error) {
	type rawSuite struct {
		ScriptName   string `json:"script_name"`
		WorkflowName string `json:"workflow_name"`
		Invocations  []json.RawMessage
	}
	var spec struct {
		Phases []struct {
			Name   string
			Suite  string
			Suites []string
			OnPass struct{ To string } `json:"on_pass"`
		}
		Suites map[string]rawSuite
	}
	if err := json.Unmarshal(encoded, &spec); err != nil {
		return nil, err
	}
	// Match suite references with the same normalization used when parsing a live tick.
	suites := make(map[PhaseType]rawSuite, len(spec.Suites))
	for name, suite := range spec.Suites {
		key := NormalizePhaseToken(name)
		if _, exists := suites[key]; exists {
			return nil, fmt.Errorf("pipeline spec declares suite %q twice", key)
		}
		suites[key] = suite
	}
	phases := make(map[PhaseType]PhaseShape, len(spec.Phases))
	for _, phase := range spec.Phases {
		id := NormalizePhaseToken(phase.Name)
		shape := PhaseShape{PhaseSuites: PhaseSuites{Phase: id}, next: NormalizePhaseToken(phase.OnPass.To)}
		names := phase.Suites
		if phase.Suite != "" {
			names = []string{phase.Suite}
		}
		for _, name := range names {
			key := NormalizePhaseToken(name)
			suite, ok := suites[key]
			if !ok {
				return nil, fmt.Errorf("phase %s references unknown suite %q", phase.Name, name)
			}
			shape.Suites = append(shape.Suites, SuiteWorkflow{
				Name:               string(key),
				ScriptName:         strings.TrimSpace(suite.ScriptName),
				WorkflowName:       strings.TrimSpace(suite.WorkflowName),
				ValidatorPhaseName: ValidatorPhaseName(id, len(suite.Invocations) != 0),
			})
		}
		phases[id] = shape
	}
	return phases, nil
}

func compareRegisteredSpecs(previous, candidate []byte) error {
	before, err := DecodeSpecShape(previous)
	if err != nil {
		return fmt.Errorf("read registered phases: %w", err)
	}
	after, err := DecodeSpecShape(candidate)
	if err != nil {
		return fmt.Errorf("read proposed phases: %w", err)
	}
	for _, phase := range slices.Sorted(maps.Keys(after)) {
		old, ok := before[phase]
		current := after[phase]
		if !ok {
			return fmt.Errorf("%w: added phase %s", ErrPipelineSpecShape, phase)
		}
		if old.next != current.next {
			return fmt.Errorf("%w: phase %s successor changed from %q to %q", ErrPipelineSpecShape, phase, old.next, current.next)
		}
		oldValidators, currentValidators := old.PhaseValidators().Validators, current.PhaseValidators().Validators
		for _, v := range currentValidators {
			if !slices.Contains(oldValidators, v) {
				return fmt.Errorf("%w: phase %s added validator %s", ErrPipelineSpecShape, phase, v.label())
			}
		}
		for _, v := range oldValidators {
			if !slices.Contains(currentValidators, v) {
				return fmt.Errorf("%w: phase %s removed validator %s", ErrPipelineSpecShape, phase, v.label())
			}
		}
		// Legacy phases could run multiple dispatch suites on the same workflow.
		if len(old.Suites) != len(current.Suites) {
			return fmt.Errorf("%w: phase %s changed from %d suites to %d", ErrPipelineSpecShape, phase, len(old.Suites), len(current.Suites))
		}
		delete(before, phase)
	}
	if missing := slices.Sorted(maps.Keys(before)); len(missing) != 0 {
		return fmt.Errorf("%w: removed phase %s", ErrPipelineSpecShape, missing[0])
	}
	return nil
}
