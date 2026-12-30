/*
Copyright 2026 The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package controller

import (
	"context"
	"testing"

	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	workloadsv1alpha1 "sigs.k8s.io/workload-class/api/v1alpha1"

	gkev1 "github.com/gke-labs/workload-class/api/v1"
)

func TestGuardrailCapacityConstraints(t *testing.T) {
	testCases := []struct {
		name            string
		guardrailJSONs  []string
		wantEnforcement gkev1.EnforcementMode
		wantMinRatio    int
		wantFallback    bool
		wantErr         bool
	}{
		{
			name:            "empty_guardrails_returns_defaults",
			guardrailJSONs:  nil,
			wantEnforcement: gkev1.AllowedEnforcementMode,
			wantMinRatio:    0,
			wantFallback:    true,
		},
		{
			name: "most_restrictive_across_multiple_guardrails",
			guardrailJSONs: []string{
				`{"enforcementMode": "Allowed", "minSpotRatio": "20%", "fallback": {"allowFallbackToOnDemand": true}}`,
				`{"enforcementMode": "Required", "minSpotRatio": "60%"}`,
			},
			wantEnforcement: gkev1.RequiredEnforcementMode,
			wantMinRatio:    60,
			wantFallback:    true,
		},
		{
			name: "forbidden_overrides_required_and_resets_min_spot_ratio_to_zero",
			guardrailJSONs: []string{
				`{"enforcementMode": "Required", "minSpotRatio": "50%"}`,
				`{"enforcementMode": "Forbidden", "fallback": {"allowFallbackToOnDemand": false}}`,
			},
			wantEnforcement: gkev1.ForbiddenEnforcementMode,
			wantMinRatio:    0,
			wantFallback:    false,
		},
		{
			name: "forbidden_preceding_required_is_not_overwritten",
			guardrailJSONs: []string{
				`{"enforcementMode": "Forbidden"}`,
				`{"enforcementMode": "Required", "minSpotRatio": "50%"}`,
			},
			wantEnforcement: gkev1.ForbiddenEnforcementMode,
			wantMinRatio:    0,
			wantFallback:    true,
		},
		{
			name: "fallback_disallowed_by_zero_max_fallback_ratio",
			guardrailJSONs: []string{
				`{"fallback": {"maxFallbackRatio": "0%"}}`,
			},
			wantEnforcement: gkev1.AllowedEnforcementMode,
			wantMinRatio:    0,
			wantFallback:    false,
		},
		{
			name: "malformed_guardrail_json_returns_error_and_still_processes_valid_guardrails",
			guardrailJSONs: []string{
				`{"unknownField": true}`,
				`{"enforcementMode": "Required", "minSpotRatio": "50%"}`,
			},
			wantEnforcement: gkev1.RequiredEnforcementMode,
			wantMinRatio:    50,
			wantFallback:    true,
			wantErr:         true,
		},
		{
			name: "invalid_guardrail_min_spot_ratio_returns_error",
			guardrailJSONs: []string{
				`{"enforcementMode": "Required", "minSpotRatio": "invalid%"}`,
			},
			wantEnforcement: gkev1.RequiredEnforcementMode,
			wantMinRatio:    0,
			wantFallback:    true,
			wantErr:         true,
		},
		{
			name: "out_of_range_guardrail_min_spot_ratio_returns_error",
			guardrailJSONs: []string{
				`{"enforcementMode": "Required", "minSpotRatio": "150%"}`,
			},
			wantEnforcement: gkev1.RequiredEnforcementMode,
			wantMinRatio:    0,
			wantFallback:    true,
			wantErr:         true,
		},
		{
			name: "negative_guardrail_min_spot_ratio_returns_error",
			guardrailJSONs: []string{
				`{"minSpotRatio": "-10%"}`,
			},
			wantEnforcement: gkev1.AllowedEnforcementMode,
			wantMinRatio:    0,
			wantFallback:    true,
			wantErr:         true,
		},
		{
			name: "unsuffixed_guardrail_min_spot_ratio_returns_error",
			guardrailJSONs: []string{
				`{"minSpotRatio": "60"}`,
			},
			wantEnforcement: gkev1.AllowedEnforcementMode,
			wantMinRatio:    0,
			wantFallback:    true,
			wantErr:         true,
		},
		{
			name: "invalid_guardrail_min_spot_ratio_still_applies_fallback_constraints",
			guardrailJSONs: []string{
				`{"minSpotRatio": "150%", "fallback": {"allowFallbackToOnDemand": false}}`,
			},
			wantEnforcement: gkev1.AllowedEnforcementMode,
			wantMinRatio:    0,
			wantFallback:    false,
			wantErr:         true,
		},
		{
			name:            "zero_percent_max_fallback_ratio_disallows_fallback",
			guardrailJSONs:  []string{`{"fallback": {"maxFallbackRatio": "0%"}}`},
			wantEnforcement: gkev1.AllowedEnforcementMode,
			wantFallback:    false,
		},
		{
			name:            "zero_integer_max_fallback_ratio_disallows_fallback",
			guardrailJSONs:  []string{`{"fallback": {"maxFallbackRatio": 0}}`},
			wantEnforcement: gkev1.AllowedEnforcementMode,
			wantFallback:    false,
		},
		{
			name:            "positive_max_fallback_ratio_allows_fallback",
			guardrailJSONs:  []string{`{"fallback": {"maxFallbackRatio": "25%"}}`},
			wantEnforcement: gkev1.AllowedEnforcementMode,
			wantFallback:    true,
		},
		{
			name:            "negative_max_fallback_ratio_returns_error",
			guardrailJSONs:  []string{`{"fallback": {"maxFallbackRatio": -1}}`},
			wantEnforcement: gkev1.AllowedEnforcementMode,
			wantFallback:    true,
			wantErr:         true,
		},
		{
			name:            "malformed_max_fallback_ratio_returns_error",
			guardrailJSONs:  []string{`{"fallback": {"maxFallbackRatio": "abc"}}`},
			wantEnforcement: gkev1.AllowedEnforcementMode,
			wantFallback:    true,
			wantErr:         true,
		},
		{
			name:            "out_of_range_max_fallback_ratio_returns_error",
			guardrailJSONs:  []string{`{"fallback": {"maxFallbackRatio": "150%"}}`},
			wantEnforcement: gkev1.AllowedEnforcementMode,
			wantFallback:    true,
			wantErr:         true,
		},
		{
			name:            "unsuffixed_zero_max_fallback_ratio_returns_error",
			guardrailJSONs:  []string{`{"fallback": {"maxFallbackRatio": "0"}}`},
			wantEnforcement: gkev1.AllowedEnforcementMode,
			wantFallback:    true,
			wantErr:         true,
		},
		{
			name: "invalid_guardrail_enforcement_mode_returns_error",
			guardrailJSONs: []string{
				`{"enforcementMode": "InvalidMode"}`,
			},
			wantEnforcement: gkev1.AllowedEnforcementMode,
			wantMinRatio:    0,
			wantFallback:    true,
			wantErr:         true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			guardrails := make([]workloadsv1alpha1.WorkloadClassGuardrail, 0, len(tc.guardrailJSONs))
			for i, raw := range tc.guardrailJSONs {
				guardrails = append(guardrails, workloadsv1alpha1.WorkloadClassGuardrail{
					ObjectMeta: metav1.ObjectMeta{Name: "g-" + string(rune('a'+i))},
					Spec: workloadsv1alpha1.WorkloadClassGuardrailSpec{
						Constraints: workloadsv1alpha1.Constraints{
							Placement: []workloadsv1alpha1.PluginConstraint{
								{
									Name:       gkev1.PluginNameGKESpotPlacement,
									Parameters: &apiextensionsv1.JSON{Raw: []byte(raw)},
								},
							},
						},
					},
				})
			}

			gotEnforcement, gotMinRatio, gotFallback, err := guardrailCapacityConstraints(context.Background(), guardrails)
			if (err != nil) != tc.wantErr {
				t.Errorf("got err = %v, wantErr %v", err, tc.wantErr)
			}
			if gotEnforcement != tc.wantEnforcement {
				t.Errorf("got enforcementMode = %q, want %q", gotEnforcement, tc.wantEnforcement)
			}
			if gotMinRatio != tc.wantMinRatio {
				t.Errorf("got minSpotRatio = %d, want %d", gotMinRatio, tc.wantMinRatio)
			}
			if gotFallback != tc.wantFallback {
				t.Errorf("got allowFallback = %v, want %v", gotFallback, tc.wantFallback)
			}
		})
	}
}

func TestValidateCapacityStrategy(t *testing.T) {
	testCases := []struct {
		name             string
		capacityStrategy *workloadsv1alpha1.CapacityStrategy
		guardrailJSONs   []string
		wantViolations   []string
	}{
		{
			name: "no_guardrails_is_valid",
			capacityStrategy: &workloadsv1alpha1.CapacityStrategy{
				Type:      workloadsv1alpha1.SpotPlacementTypeSpot,
				SpotRatio: "50%",
				Action:    workloadsv1alpha1.FallbackActionFallbackToOnDemand,
			},
			guardrailJSONs: nil,
			wantViolations: nil,
		},
		{
			name:             "nil_capacity_strategy_allowed_when_enforcement_is_allowed",
			capacityStrategy: nil,
			guardrailJSONs:   []string{`{"enforcementMode": "Allowed", "minSpotRatio": "50%"}`},
			wantViolations:   nil,
		},
		{
			name: "on_demand_allowed_when_enforcement_is_allowed_with_min_spot_ratio",
			capacityStrategy: &workloadsv1alpha1.CapacityStrategy{
				Type: workloadsv1alpha1.SpotPlacementTypeOnDemand,
			},
			guardrailJSONs: []string{`{"enforcementMode": "Allowed", "minSpotRatio": "50%"}`},
			wantViolations: nil,
		},
		{
			name:             "nil_capacity_strategy_fails_when_enforcement_is_required",
			capacityStrategy: nil,
			guardrailJSONs:   []string{`{"enforcementMode": "Required"}`},
			wantViolations:   []string{"capacityStrategy is required when guardrail enforcementMode is Required"},
		},
		{
			name: "on_demand_fails_when_enforcement_is_required",
			capacityStrategy: &workloadsv1alpha1.CapacityStrategy{
				Type: workloadsv1alpha1.SpotPlacementTypeOnDemand,
			},
			guardrailJSONs: []string{`{"enforcementMode": "Required"}`},
			wantViolations: []string{"capacityStrategy type OnDemand is not allowed when guardrail enforcementMode is Required"},
		},
		{
			name: "zero_spot_ratio_fails_when_enforcement_is_required",
			capacityStrategy: &workloadsv1alpha1.CapacityStrategy{
				Type:      workloadsv1alpha1.SpotPlacementTypeSpot,
				SpotRatio: "0%",
			},
			guardrailJSONs: []string{`{"enforcementMode": "Required"}`},
			wantViolations: []string{"spotRatio cannot be 0% when guardrail enforcementMode is Required"},
		},
		{
			name: "spot_fails_when_enforcement_is_forbidden",
			capacityStrategy: &workloadsv1alpha1.CapacityStrategy{
				Type: workloadsv1alpha1.SpotPlacementTypeSpot,
			},
			guardrailJSONs: []string{`{"enforcementMode": "Forbidden"}`},
			wantViolations: []string{"capacityStrategy type Spot is not allowed when guardrail enforcementMode is Forbidden"},
		},
		{
			name: "spot_ratio_below_guardrail_min_spot_ratio_fails",
			capacityStrategy: &workloadsv1alpha1.CapacityStrategy{
				Type:      workloadsv1alpha1.SpotPlacementTypeSpot,
				SpotRatio: "40%",
			},
			guardrailJSONs: []string{
				`{"minSpotRatio": "30%"}`,
				`{"minSpotRatio": "60%"}`,
			},
			wantViolations: []string{"spotRatio 40% is less than guardrail minSpotRatio 60%"},
		},
		{
			name: "fallback_to_on_demand_fails_when_guardrail_disallows_fallback",
			capacityStrategy: &workloadsv1alpha1.CapacityStrategy{
				Type:      workloadsv1alpha1.SpotPlacementTypeSpot,
				SpotRatio: "80%",
				Action:    workloadsv1alpha1.FallbackActionFallbackToOnDemand,
			},
			guardrailJSONs: []string{
				`{"fallback": {"allowFallbackToOnDemand": false}}`,
			},
			wantViolations: []string{"fallback action FallbackToOnDemand is not allowed when guardrail disallows fallback to OnDemand"},
		},
		{
			name: "fallback_to_on_demand_ignored_for_on_demand_type_when_guardrail_disallows_fallback",
			capacityStrategy: &workloadsv1alpha1.CapacityStrategy{
				Type:   workloadsv1alpha1.SpotPlacementTypeOnDemand,
				Action: workloadsv1alpha1.FallbackActionFallbackToOnDemand,
			},
			guardrailJSONs: []string{
				`{"fallback": {"allowFallbackToOnDemand": false}}`,
			},
			wantViolations: nil,
		},
		{
			name: "multiple_simultaneous_violations_are_all_returned",
			capacityStrategy: &workloadsv1alpha1.CapacityStrategy{
				Type:      workloadsv1alpha1.SpotPlacementTypeSpot,
				SpotRatio: "40%",
				Action:    workloadsv1alpha1.FallbackActionFallbackToOnDemand,
			},
			guardrailJSONs: []string{
				`{"minSpotRatio": "60%", "fallback": {"allowFallbackToOnDemand": false}}`,
			},
			wantViolations: []string{
				"spotRatio 40% is less than guardrail minSpotRatio 60%",
				"fallback action FallbackToOnDemand is not allowed when guardrail disallows fallback to OnDemand",
			},
		},
		{
			name:             "empty_capacity_strategy_uses_defaults_and_passes_required_guardrail",
			capacityStrategy: &workloadsv1alpha1.CapacityStrategy{},
			guardrailJSONs: []string{
				`{"enforcementMode": "Required", "minSpotRatio": "80%", "fallback": {"allowFallbackToOnDemand": false}}`,
			},
			wantViolations: nil,
		},
		{
			name: "valid_spot_capacity_strategy_passes_all_constraints",
			capacityStrategy: &workloadsv1alpha1.CapacityStrategy{
				Type:      workloadsv1alpha1.SpotPlacementTypeSpot,
				SpotRatio: "80%",
				Action:    workloadsv1alpha1.FallbackActionFail,
			},
			guardrailJSONs: []string{
				`{"enforcementMode": "Required", "minSpotRatio": "60%", "fallback": {"allowFallbackToOnDemand": false}}`,
			},
			wantViolations: nil,
		},
		{
			name:             "malformed_guardrail_parameters_fails_closed",
			capacityStrategy: nil,
			guardrailJSONs: []string{
				`{"unknownField": true}`,
			},
			wantViolations: []string{
				`failed to parse guardrail parameters: invalid gke-spot-placement parameters: json: unknown field "unknownField"`,
			},
		},
		{
			name: "invalid_spot_ratio_fails_closed",
			capacityStrategy: &workloadsv1alpha1.CapacityStrategy{
				Type:      workloadsv1alpha1.SpotPlacementTypeSpot,
				SpotRatio: "invalid%",
			},
			guardrailJSONs: []string{
				`{"enforcementMode": "Required", "minSpotRatio": "60%"}`,
			},
			wantViolations: []string{
				`invalid spotRatio "invalid%": must be an integer percentage between 0% and 100%`,
			},
		},
		{
			name: "out_of_range_guardrail_min_spot_ratio_fails_closed",
			capacityStrategy: &workloadsv1alpha1.CapacityStrategy{
				Type:      workloadsv1alpha1.SpotPlacementTypeSpot,
				SpotRatio: "80%",
			},
			guardrailJSONs: []string{
				`{"enforcementMode": "Required", "minSpotRatio": "150%"}`,
			},
			wantViolations: []string{
				`failed to parse guardrail parameters: guardrail has invalid minSpotRatio "150%": must be an integer percentage between 0% and 100%`,
			},
		},
		{
			name: "invalid_guardrail_parameters_are_reported_in_a_stable_order_without_guardrail_names",
			capacityStrategy: &workloadsv1alpha1.CapacityStrategy{
				Type:      workloadsv1alpha1.SpotPlacementTypeSpot,
				SpotRatio: "80%",
			},
			guardrailJSONs: []string{
				`{"minSpotRatio": "150%"}`,
				`{"enforcementMode": "Bogus"}`,
				`{"minSpotRatio": "150%"}`,
			},
			wantViolations: []string{
				`failed to parse guardrail parameters: guardrail has invalid enforcementMode "Bogus": must be one of Allowed, Required, Forbidden; guardrail has invalid minSpotRatio "150%": must be an integer percentage between 0% and 100%`,
			},
		},
		{
			name: "invalid_guardrail_max_fallback_ratio_fails_closed",
			capacityStrategy: &workloadsv1alpha1.CapacityStrategy{
				Type:   workloadsv1alpha1.SpotPlacementTypeSpot,
				Action: workloadsv1alpha1.FallbackActionFallbackToOnDemand,
			},
			guardrailJSONs: []string{
				`{"fallback": {"maxFallbackRatio": -1}}`,
			},
			wantViolations: []string{
				`failed to parse guardrail parameters: guardrail has invalid fallback.maxFallbackRatio "-1": must be non-negative`,
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			guardrails := make([]workloadsv1alpha1.WorkloadClassGuardrail, 0, len(tc.guardrailJSONs))
			for i, raw := range tc.guardrailJSONs {
				guardrails = append(guardrails, workloadsv1alpha1.WorkloadClassGuardrail{
					ObjectMeta: metav1.ObjectMeta{Name: "g-" + string(rune('a'+i))},
					Spec: workloadsv1alpha1.WorkloadClassGuardrailSpec{
						Constraints: workloadsv1alpha1.Constraints{
							Placement: []workloadsv1alpha1.PluginConstraint{
								{
									Name:       gkev1.PluginNameGKESpotPlacement,
									Parameters: &apiextensionsv1.JSON{Raw: []byte(raw)},
								},
							},
						},
					},
				})
			}

			wc := &workloadsv1alpha1.WorkloadClass{
				ObjectMeta: metav1.ObjectMeta{Name: "test-wc"},
				Spec: workloadsv1alpha1.WorkloadClassSpec{
					CapacityStrategy: tc.capacityStrategy,
				},
			}

			got := validateCapacityStrategy(context.Background(), wc, guardrails)
			if len(got) != len(tc.wantViolations) {
				t.Fatalf("got violations %v, want %v", got, tc.wantViolations)
			}
			for i := range got {
				if got[i] != tc.wantViolations[i] {
					t.Errorf("violation[%d] = %q, want %q", i, got[i], tc.wantViolations[i])
				}
			}
		})
	}
}
