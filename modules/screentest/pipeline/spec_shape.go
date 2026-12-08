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

// ErrPipelineSpecShape marks an incompatible registration for an existing script version.
var ErrPipelineSpecShape = errors.New("pipeline spec shape changed")

type registeredPhaseShape struct {
	next       PhaseType
	validators []Validator
}

// For a validated linear pipeline, the phase names and passing edges determine
// the entire chain even when the spec declares the phases in another order.
func registeredPhaseShapes(encoded []byte) (map[PhaseType]registeredPhaseShape, error) {
	var spec struct {
		Phases []struct {
			Name   string
			Suite  string
			Suites []string
			OnPass struct{ To string } `json:"on_pass"`
		}
		Suites map[string]struct {
			ScriptName   string `json:"script_name"`
			WorkflowName string `json:"workflow_name"`
			Invocations  []json.RawMessage
		}
	}
	if err := json.Unmarshal(encoded, &spec); err != nil {
		return nil, err
	}
	suites := make(map[string]Validator, len(spec.Suites))
	for name, s := range spec.Suites {
		name = strings.TrimSpace(name)
		v := Validator{ScriptName: strings.TrimSpace(s.ScriptName), WorkflowName: testnames.NormalizeTestWorkflowName(strings.TrimSpace(s.WorkflowName))}
		if len(s.Invocations) != 0 {
			v.SuiteName = name
		}
		suites[name] = v
	}
	phases := make(map[PhaseType]registeredPhaseShape, len(spec.Phases))
	for _, phase := range spec.Phases {
		shape := registeredPhaseShape{next: NormalizePhaseToken(phase.OnPass.To)}
		names := phase.Suites
		if phase.Suite != "" {
			names = []string{phase.Suite}
		}
		for _, name := range names {
			v, ok := suites[strings.TrimSpace(name)]
			if !ok {
				return nil, fmt.Errorf("phase %s references unknown suite %q", phase.Name, name)
			}
			shape.validators = append(shape.validators, v)
		}
		phases[NormalizePhaseToken(phase.Name)] = shape
	}
	return phases, nil
}

func compareRegisteredSpecs(previous, candidate []byte) error {
	before, err := registeredPhaseShapes(previous)
	if err != nil {
		return fmt.Errorf("read registered phases: %w", err)
	}
	after, err := registeredPhaseShapes(candidate)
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
		for _, v := range current.validators {
			if !slices.Contains(old.validators, v) {
				return fmt.Errorf("%w: phase %s added validator %s", ErrPipelineSpecShape, phase, v.label())
			}
		}
		for _, v := range old.validators {
			if !slices.Contains(current.validators, v) {
				return fmt.Errorf("%w: phase %s removed validator %s", ErrPipelineSpecShape, phase, v.label())
			}
		}
		delete(before, phase)
	}
	if missing := slices.Sorted(maps.Keys(before)); len(missing) != 0 {
		return fmt.Errorf("%w: removed phase %s", ErrPipelineSpecShape, missing[0])
	}
	return nil
}
