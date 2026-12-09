// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptrt

import (
	"log/slog"
	"testing"
)

func TestModules_GetModule(t *testing.T) {
	mod := ModuleFunc("test module", func(s *Session, l *slog.Logger) StarDict {
		return StarDict{}
	})
	modules := NewModules(WithModule("mymod", mod))

	got, ok := modules.GetModule("mymod")
	if !ok {
		t.Fatal("GetModule(\"mymod\"): want ok=true, got false")
	}
	if got != mod {
		t.Errorf("GetModule(\"mymod\"): want same module instance, got %p", got)
	}

	_, ok = modules.GetModule("nonexistent")
	if ok {
		t.Error("GetModule(\"nonexistent\"): want ok=false, got true")
	}
}

type testClonableModule struct {
	id     int
	clones int
}

func (m *testClonableModule) Doc() string { return "clonable" }
func (m *testClonableModule) ToStarDict(_ *Session, _ *slog.Logger) StarDict {
	return StarDict{}
}

func (m *testClonableModule) CloneForRuntime() Module {
	m.clones++
	return &testClonableModule{id: m.clones}
}

func TestRuntime_Clone(t *testing.T) {
	immut := ModuleFunc("immutable", func(_ *Session, _ *slog.Logger) StarDict { return StarDict{} })
	clonableNamed := &testClonableModule{}
	clonableBuiltin := &testClonableModule{}

	rt := NewRuntime(slog.Default())
	rt.LoadModules(NewModules(
		WithModule("immut", immut),
		WithModule("clonable", clonableNamed),
		WithBuiltin(clonableBuiltin),
	))

	clone1 := rt.Clone()
	clone2 := rt.Clone()

	if clone1 == rt || clone2 == rt || clone1 == clone2 {
		t.Fatalf("Clone() must return distinct Runtime instances: rt=%p clone1=%p clone2=%p", rt, clone1, clone2)
	}
	if clone1.namedModules["immut"] != immut || clone2.namedModules["immut"] != immut {
		t.Fatal("Clone() did not share immutable named module")
	}
	if clone1.namedModules["clonable"] == clonableNamed || clone2.namedModules["clonable"] == clonableNamed || clone1.namedModules["clonable"] == clone2.namedModules["clonable"] {
		t.Fatal("Clone() did not isolate RuntimeClonableModule named module")
	}
	if clone1.builtinModules[0] == clonableBuiltin || clone2.builtinModules[0] == clonableBuiltin || clone1.builtinModules[0] == clone2.builtinModules[0] {
		t.Fatal("Clone() did not isolate RuntimeClonableModule builtin module")
	}

	// Mutating a clone via LoadModules must not affect the template or sibling clones.
	extra := ModuleFunc("extra", func(_ *Session, _ *slog.Logger) StarDict { return StarDict{} })
	clone1.LoadModules(NewModules(WithModule("extra", extra)))
	if rt.ModuleLoaded("extra") || clone2.ModuleLoaded("extra") {
		t.Fatal("LoadModules on clone leaked into template or sibling clone")
	}
	if _, err := clone2.GetStarType("File"); err != nil {
		t.Fatalf("clone2.GetStarType(\"File\") error = %v", err)
	}
}
