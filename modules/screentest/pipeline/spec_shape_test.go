// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package pipeline

import (
	"errors"
	"strings"
	"testing"
)

func TestCompareRegisteredSpecs(t *testing.T) {
	t.Parallel()
	const first = `{"name":"SNST","suites":["smoke"],"on_pass":{"to":"MNST"}}`
	const last = `{"name":"MNST","suites":["multi"],"on_pass":{"to_role":"healthy"}}`
	const spec = `{"phases":[` + first + `,` + last + `],"suites":{
		"smoke":{"script_name":"st","workflow_name":"dispatch","invocations":[{}]},
		"multi":{"script_name":"st","workflow_name":"multi_node"}
	}}`
	equivalent := strings.NewReplacer(
		first+","+last, strings.Replace(last, `"suites":["multi"]`, `"suite":"multi"`, 1)+","+strings.Replace(first, `"suites":["smoke"]`, `"suite":"QUICK"`, 1),
		`"smoke":`, `"quick":`,
		`"workflow_name":"dispatch"`, `"workflow_name":"screen_test_dispatch"`,
		`"invocations":[{}]`, `"invocations":[{},{}]`,
	).Replace(spec)
	if err := compareRegisteredSpecs([]byte(spec), []byte(equivalent)); err != nil {
		t.Fatalf("equivalent spec: %v", err)
	}
	for _, tc := range []struct{ name, candidate, want string }{
		{"missing suite", strings.Replace(spec, `"suites":["smoke"],`, "", 1), "phase SNST names no suite"},
		{"both suite forms", strings.Replace(spec, `"suites":["smoke"]`, `"suite":"multi","suites":["smoke"]`, 1), "phase SNST declares both suite and suites"},
		{"multiple suites", strings.Replace(spec, `["smoke"]`, `["smoke","multi"]`, 1), "phase SNST declares 2 suites"},
		{"reversed chain", strings.NewReplacer(`"to":"MNST"`, `"to_role":"healthy"`, `"to_role":"healthy"`, `"to":"SNST"`).Replace(spec), "successor"},
		{"dispatch becomes unscoped", strings.Replace(spec, `,"invocations":[{}]`, "", 1), "phase SNST changed validator from st/screen_test_dispatch in suite SNST to st/screen_test_dispatch"},
		{"validator moved", strings.NewReplacer(`["smoke"]`, `["multi"]`, `["multi"]`, `["smoke"]`).Replace(spec), "phase MNST changed validator from st/screen_test_multi_node to st/screen_test_dispatch in suite MNST"},
		{"script changed", strings.ReplaceAll(spec, `"script_name":"st"`, `"script_name":"other"`), "other/screen_test_"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := compareRegisteredSpecs([]byte(spec), []byte(tc.candidate))
			if !errors.Is(err, ErrPipelineSpecShape) || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("registration error = %v, want shape conflict containing %q", err, tc.want)
			}
		})
	}
}
