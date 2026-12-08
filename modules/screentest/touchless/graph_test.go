// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Tests for the phase graph
package touchless

import (
	"strings"
	"testing"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
)

func TestInvertEdges(t *testing.T) {
	needs, err := invertEdges(testPhases())
	if err != nil {
		t.Fatalf("invertEdges: %v", err)
	}
	if got := needs["MNST"]; len(got) != 1 || got[0] != "SNST" {
		t.Errorf("MNST needs = %v, want [SNST]", got)
	}
	if got := needs["SNST"]; len(got) != 0 {
		t.Errorf("SNST needs = %v, want none", got)
	}
}

func TestInvertEdgesRejectsDanglingTarget(t *testing.T) {
	_, err := invertEdges([]phaseSpec{{Name: "SNST", Role: "screening", OnPassTo: "GHOST"}})
	if err == nil || !strings.Contains(err.Error(), "GHOST") {
		t.Errorf("dangling target error = %v, want error naming GHOST", err)
	}
}

func TestInvertEdgesRejectsCycle(t *testing.T) {
	_, err := invertEdges([]phaseSpec{
		{Name: "A", Role: "r1", OnPassTo: "B"},
		{Name: "B", Role: "r2", OnPassTo: "A"},
	})
	if err == nil || !strings.Contains(err.Error(), "cycle") {
		t.Errorf("cycle error = %v, want error naming the cycle", err)
	}
}

func TestInvertEdgesRejectsSelfEdge(t *testing.T) {
	_, err := invertEdges([]phaseSpec{{Name: "A", Role: "r1", OnPassTo: "A"}})
	if err == nil || !strings.Contains(err.Error(), "cycle") {
		t.Errorf("self-edge error = %v, want cycle error", err)
	}
}

func TestInvertEdgesRejectsDuplicatePhase(t *testing.T) {
	_, err := invertEdges([]phaseSpec{
		{Name: "A", Role: "r1", OnPassToGraduationRole: "healthy"},
		{Name: "A", Role: "r2", OnPassToGraduationRole: "healthy"},
	})
	if err == nil || !strings.Contains(err.Error(), "more than once") {
		t.Errorf("duplicate phase error = %v, want error naming the duplication", err)
	}
}

// validateDeclaredPassMechanisms reads the resolved NextPhaseRole, so every call
// here resolves first, the way parsePipelineSpec sequences the two
func TestValidateDeclaredGraduation(t *testing.T) {
	resolved, err := resolveNextPhaseRoles(testPhases())
	if err != nil {
		t.Fatalf("resolveNextPhaseRoles: %v", err)
	}
	if err := validateDeclaredPassMechanisms(resolved); err != nil {
		t.Fatalf("valid spec rejected: %v", err)
	}

	tests := []struct {
		name   string
		phases []phaseSpec
		want   string
	}{
		{
			name: "history across roles rejected",
			phases: []phaseSpec{
				{Name: "A", Role: "r1", OnPassTo: "B", OnPassMechanism: passMechanismHistory},
				{Name: "B", Role: "r2", OnPassToGraduationRole: "healthy"},
			},
			want: "requires a move",
		},
		{
			name: "move within one role rejected",
			phases: []phaseSpec{
				{Name: "A", Role: "r1", OnPassTo: "B", OnPassMechanism: passMechanismMove},
				{Name: "B", Role: "r1", OnPassToGraduationRole: "healthy"},
			},
			want: "requires history",
		},
		{
			name:   "unknown mechanism rejected",
			phases: []phaseSpec{{Name: "A", Role: "r1", OnPassTo: "A2", OnPassMechanism: "teleportation"}, {Name: "A2", Role: "r1", OnPassToGraduationRole: "healthy"}},
			want:   "unknown pass mechanism",
		},
		{
			name:   "dead end rejected",
			phases: []phaseSpec{{Name: "A", Role: "r1"}},
			want:   "no defined future",
		},
		{
			name:   "mechanism on a terminal rejected",
			phases: []phaseSpec{{Name: "A", Role: "r1", OnPassToGraduationRole: "healthy", OnPassMechanism: passMechanismMove}},
			want:   "terminal",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			phases, err := resolveNextPhaseRoles(tt.phases)
			if err != nil {
				t.Fatalf("resolveNextPhaseRoles: %v", err)
			}
			err = validateDeclaredPassMechanisms(phases)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Errorf("error = %v, want containing %q", err, tt.want)
			}
		})
	}
}

func TestResolveNextPhaseRolesRejectsDuplicatePhase(t *testing.T) {
	_, err := resolveNextPhaseRoles([]phaseSpec{
		{Name: "A", Role: "r1", OnPassToGraduationRole: "healthy"},
		{Name: "A", Role: "r2", OnPassToGraduationRole: "healthy"},
	})
	if err == nil {
		t.Error("duplicate phase silently resolved last-writer-wins")
	}
}

// an edge without a mechanism has no defined graduation; the error must teach
// the fix rather than print an empty mechanism name
func TestValidateRejectsEdgeWithoutMechanism(t *testing.T) {
	phases, err := resolveNextPhaseRoles([]phaseSpec{
		{Name: "SNST", Role: "screening", OnPassTo: "MNST"},
		{Name: "MNST", Role: "screening", OnPassToGraduationRole: "screening"},
	})
	if err != nil {
		t.Fatalf("resolveNextPhaseRoles: %v", err)
	}
	err = validateDeclaredPassMechanisms(phases)
	if err == nil || !strings.Contains(err.Error(), "via") {
		t.Errorf("edge without via = %v, want an error naming via", err)
	}
}

// a call that skips resolveNextPhaseRoles must refuse rather than compare
// roles against the unresolved empty string, where a move arm would pass
// for any phase whose own role is merely non-empty
func TestValidateRefusesUnresolvedNextPhaseRoles(t *testing.T) {
	err := validateDeclaredPassMechanisms([]phaseSpec{
		{Name: "SNST", Role: "screening", OnPassTo: "MNST", OnPassMechanism: passMechanismMove},
		{Name: "MNST", Role: "screening", OnPassToGraduationRole: "screening"},
	})
	if err == nil || !strings.Contains(err.Error(), "before next-phase roles resolved") {
		t.Errorf("misordered call = %v, want the producer-bug refusal", err)
	}
}

func TestPhaseGraphOnProductionShapes(t *testing.T) {
	breakfix := map[string]any{"node": map[string]any{"to_role": "breakfix"}}

	t.Run("nvl72", func(t *testing.T) {
		phases := nvl72Phases(t)

		needs, err := invertEdges(phases)
		if err != nil {
			t.Fatalf("invertEdges: %v", err)
		}
		wantNeeds := map[pipeline.PhaseType][]pipeline.PhaseType{
			"SNST": {}, "MNST": {"SNST"}, "MRST": {"MNST"}, "WLST": {"MRST"},
		}
		for phase, want := range wantNeeds {
			got := needs[phase]
			if len(got) != len(want) || (len(want) > 0 && got[0] != want[0]) {
				t.Errorf("needs[%s] = %v, want %v", phase, got, want)
			}
		}

		resolved, err := resolveNextPhaseRoles(phases)
		if err != nil {
			t.Fatalf("resolveNextPhaseRoles: %v", err)
		}
		wantNextPhaseRoles := map[pipeline.PhaseType]string{
			"SNST": "screening", "MNST": "multi_rack", "MRST": "multi_rack", "WLST": "",
		}
		terminals := 0
		for _, phase := range resolved {
			if phase.NextPhaseRole != wantNextPhaseRoles[phase.Name] {
				t.Errorf("%s next-phase role = %q, want %q", phase.Name, phase.NextPhaseRole, wantNextPhaseRoles[phase.Name])
			}
			if phase.Terminal() {
				terminals++
				if phase.Name != "WLST" {
					t.Errorf("%s reads as terminal", phase.Name)
				}
			}
		}
		if terminals != 1 {
			t.Errorf("terminal count = %d, want exactly WLST", terminals)
		}
		if err := validateDeclaredPassMechanisms(resolved); err != nil {
			t.Fatalf("validateDeclaredPassMechanisms: %v", err)
		}
	})

	t.Run("mechanism contradicting the roles is rejected", func(t *testing.T) {
		phases := parseAllPhases(t, []map[string]any{
			{"name": "mnst", "role": "screening", "suite": "mnst", "launch": map[string]any{"unit": "domain"}, "min_nodes": 12, "on_pass": map[string]any{"to": "mrst", "via": "history"}, "on_fail": breakfix},
			{"name": "mrst", "role": "multi_rack", "suite": "mrst", "launch": map[string]any{"unit": "domain"}, "min_nodes": 24, "on_pass": map[string]any{"to_role": "healthy"}},
		})
		resolved, err := resolveNextPhaseRoles(phases)
		if err != nil {
			t.Fatalf("resolveNextPhaseRoles: %v", err)
		}
		err = validateDeclaredPassMechanisms(resolved)
		if err == nil || !strings.Contains(err.Error(), "screening") || !strings.Contains(err.Error(), "multi_rack") {
			t.Errorf("history-across-roles = %v, want an error naming both roles", err)
		}
	})

	t.Run("cycle through the whole pipeline is rejected", func(t *testing.T) {
		phases := parseAllPhases(t, []map[string]any{
			{"name": "snst", "role": "screening", "suite": "snst", "grouping": map[string]any{"unit": "node"}, "launch": map[string]any{"unit": "node"}, "on_pass": map[string]any{"to": "mnst", "via": "history"}},
			{"name": "mnst", "role": "screening", "suite": "mnst", "launch": map[string]any{"unit": "domain"}, "min_nodes": 12, "on_pass": map[string]any{"to": "snst", "via": "history"}},
		})
		if _, err := invertEdges(phases); err == nil || !strings.Contains(err.Error(), "cycle") {
			t.Errorf("two-phase loop = %v, want a cycle error", err)
		}
	})
}
