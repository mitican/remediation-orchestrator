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

// PhaseValidator pairs a pipeline phase with the validator whose history counts toward it.
type PhaseValidator struct {
	Phase     PhaseType
	Validator Validator
}

// ValidatorPhaseName is empty for plain workflows. Dispatch workflows scope their evidence to the pipeline phase.
func ValidatorPhaseName(phase PhaseType, dispatch bool) string {
	if dispatch {
		return string(phase)
	}
	return ""
}

// PhaseShape describes a phase's validator and its passing edge.
type PhaseShape struct {
	PhaseValidator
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
		name := phase.Suite
		if phase.Suites != nil {
			if name != "" {
				return nil, fmt.Errorf("%w: phase %s declares both suite and suites", ErrPipelineSpecShape, id)
			}
			if len(phase.Suites) != 1 {
				return nil, fmt.Errorf("%w: phase %s declares %d suites; a phase runs exactly one suite", ErrPipelineSpecShape, id, len(phase.Suites))
			}
			name = phase.Suites[0]
		}
		key := NormalizePhaseToken(name)
		if key == "" {
			return nil, fmt.Errorf("%w: phase %s names no suite", ErrPipelineSpecShape, id)
		}
		suite, ok := suites[key]
		if !ok {
			return nil, fmt.Errorf("phase %s references unknown suite %q", phase.Name, name)
		}
		phases[id] = PhaseShape{
			PhaseValidator: PhaseValidator{
				Phase: id,
				Validator: Validator{
					PhaseName:    ValidatorPhaseName(id, len(suite.Invocations) != 0),
					ScriptName:   strings.TrimSpace(suite.ScriptName),
					WorkflowName: testnames.NormalizeTestWorkflowName(strings.TrimSpace(suite.WorkflowName)),
				},
			},
			next: NormalizePhaseToken(phase.OnPass.To),
		}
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
		if old.Validator != current.Validator {
			return fmt.Errorf("%w: phase %s changed validator from %s to %s", ErrPipelineSpecShape, phase, old.Validator.label(), current.Validator.label())
		}
		delete(before, phase)
	}
	if missing := slices.Sorted(maps.Keys(before)); len(missing) != 0 {
		return fmt.Errorf("%w: removed phase %s", ErrPipelineSpecShape, missing[0])
	}
	return nil
}
