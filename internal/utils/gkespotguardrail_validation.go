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

package utils

import (
	"fmt"
	"regexp"

	"k8s.io/apimachinery/pkg/util/intstr"

	gkev1 "github.com/gke-labs/workload-class/api/v1"
	workloadsv1alpha1 "sigs.k8s.io/workload-class/api/v1alpha1"
)

// percentagePattern matches an integer percentage between 0% and 100%.
var percentagePattern = regexp.MustCompile(`^(100|[1-9]?[0-9])%$`)

// ValidatePlacementConstraints validates only this plugin's opaque parameters.
// Other plugins own their own schemas and may use different defaults.
func ValidatePlacementConstraints(placement []workloadsv1alpha1.PluginConstraint) []string {
	violations := make([]string, 0, len(placement))
	for _, c := range placement {
		if c.Name != gkev1.PluginNameGKESpotPlacement || c.Parameters == nil {
			continue
		}
		violations = append(violations, validateGKESpotGuardrailParameters(c.Parameters.Raw)...)
	}
	return violations
}

func validateGKESpotGuardrailParameters(raw []byte) []string {
	params, err := ParseGKESpotGuardrailParameters(raw)
	if err != nil {
		return []string{fmt.Sprintf("invalid %s parameters: %v", gkev1.PluginNameGKESpotPlacement, err)}
	}

	var violations []string

	switch params.EnforcementMode {
	case "", gkev1.AllowedEnforcementMode, gkev1.RequiredEnforcementMode, gkev1.ForbiddenEnforcementMode:
	default:
		violations = append(violations, fmt.Sprintf("invalid enforcementMode %q: must be one of Allowed, Required, Forbidden", params.EnforcementMode))
	}

	if params.MinSpotRatio != nil && !percentagePattern.MatchString(*params.MinSpotRatio) {
		violations = append(violations, fmt.Sprintf("invalid minSpotRatio %q: must be an integer percentage between 0%% and 100%%", *params.MinSpotRatio))
	}

	if params.Fallback != nil && params.Fallback.MaxFallbackRatio != nil {
		mfr := params.Fallback.MaxFallbackRatio
		switch mfr.Type {
		case intstr.Int:
			if mfr.IntVal < 0 {
				violations = append(violations, fmt.Sprintf("invalid fallback.maxFallbackRatio %d: must be non-negative", mfr.IntVal))
			}
		case intstr.String:
			if !percentagePattern.MatchString(mfr.StrVal) {
				violations = append(violations, fmt.Sprintf("invalid fallback.maxFallbackRatio %q: must be an integer percentage between 0%% and 100%%", mfr.StrVal))
			}
		}
	}

	if params.Reversion != nil {
		if action := params.Reversion.RequiredReversionAction; action != nil {
			switch *action {
			case gkev1.ActiveReversionAction, gkev1.LazyReversionAction, gkev1.NoneReversionAction:
			default:
				violations = append(violations, fmt.Sprintf("invalid reversion.requiredReversionAction %q: must be one of Active, Lazy, None", *action))
			}
		}

		if params.Reversion.MaxFallbackDuration != nil && params.Reversion.MaxFallbackDuration.Duration < 0 {
			violations = append(violations, fmt.Sprintf("invalid reversion.maxFallbackDuration %q: must be non-negative", params.Reversion.MaxFallbackDuration.Duration))
		}
	}

	violations = append(violations, validateGKESpotGuardrailCombinations(params)...)

	return violations
}

// validateGKESpotGuardrailCombinations rejects gke-spot-placement guardrail parameters that are individually
// valid but contradict each other, so that no GKESpotPlacementPolicy or WorkloadClass could satisfy them.
func validateGKESpotGuardrailCombinations(params *gkev1.GKESpotGuardrailParameters) []string {
	var violations []string

	if params.MinSpotRatio != nil {
		if pct, err := ParsePercentage(*params.MinSpotRatio); err == nil {
			switch {
			case params.EnforcementMode == gkev1.RequiredEnforcementMode && pct == 0:
				violations = append(violations, `minSpotRatio "0%" contradicts enforcementMode Required: a WorkloadClass must use Spot`)
			case params.EnforcementMode == gkev1.ForbiddenEnforcementMode && pct > 0:
				violations = append(violations, fmt.Sprintf("minSpotRatio %q contradicts enforcementMode Forbidden: a WorkloadClass may not use Spot", *params.MinSpotRatio))
			}
		}
	}

	if f := params.Fallback; f != nil && f.AllowFallbackToOnDemand != nil && !*f.AllowFallbackToOnDemand &&
		f.MaxFallbackRatio != nil && maxFallbackRatioPositive(*f.MaxFallbackRatio) {
		violations = append(violations, fmt.Sprintf("fallback.maxFallbackRatio %s contradicts fallback.allowFallbackToOnDemand false", f.MaxFallbackRatio.String()))
	}

	// A guardrail requiring None reversion and setting maxFallbackDuration could never be satisfied: policies
	// with None are rejected for the duration limit, and any other action does not match the required one.
	if r := params.Reversion; r != nil && r.RequiredReversionAction != nil &&
		*r.RequiredReversionAction == gkev1.NoneReversionAction && r.MaxFallbackDuration != nil {
		violations = append(violations, "reversion.maxFallbackDuration cannot be set when reversion.requiredReversionAction is None")
	}

	return violations
}

// maxFallbackRatioPositive reports whether a maxFallbackRatio allows any Pods on fallback.
func maxFallbackRatioPositive(r intstr.IntOrString) bool {
	if r.Type == intstr.Int {
		return r.IntVal > 0
	}
	pct, err := ParsePercentage(r.StrVal)
	return err == nil && pct > 0
}
