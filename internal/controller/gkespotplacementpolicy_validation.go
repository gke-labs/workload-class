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
	"fmt"
	"slices"
	"time"

	workloadsv1alpha1 "sigs.k8s.io/workload-class/api/v1alpha1"

	gkev1 "github.com/gke-labs/workload-class/api/v1"
	"github.com/gke-labs/workload-class/internal/utils"
)

// validateSpotPolicyAgainstGuardrails returns the guardrail violations of a GKESpotPlacementPolicy: every
// gke-spot-placement entry in spec.constraints.placement must allow GKESpotPlacementPolicies (enforcementMode is not
// Forbidden) and its reversion constraints must be satisfied. Each distinct violation is reported once, and the
// violations are sorted so that the result does not depend on the order of guardrails. minDurationOnFallback is
// checked once against the strictest (smallest) maxFallbackDuration, also returned for reversion.
func validateSpotPolicyAgainstGuardrails(spotPolicy *gkev1.GKESpotPlacementPolicy, guardrails []workloadsv1alpha1.WorkloadClassGuardrail) ([]string, *time.Duration) {
	v := &spotPolicyViolations{seen: make(map[string]bool)}

	reversionAction := spotPolicy.Spec.Reversion.Action
	if reversionAction == "" {
		reversionAction = gkev1.NoneReversionAction
	}

	for _, g := range guardrails {
		v.checkPlacementConstraints(g.Spec.Constraints.Placement, reversionAction)
	}

	if minDuration := spotPolicy.Spec.Reversion.MinDurationOnFallback; minDuration != nil && v.strictestMaxFallbackDuration != nil &&
		minDuration.Duration > *v.strictestMaxFallbackDuration {
		v.add(fmt.Sprintf("minDurationOnFallback %s exceeds guardrail maxFallbackDuration %s", minDuration.Duration, *v.strictestMaxFallbackDuration))
	}

	slices.Sort(v.violations)
	return v.violations, v.strictestMaxFallbackDuration
}

// spotPolicyViolations accumulates the distinct guardrail violations of a GKESpotPlacementPolicy.
type spotPolicyViolations struct {
	violations []string
	seen       map[string]bool
	// strictestMaxFallbackDuration is the smallest valid reversion.maxFallbackDuration across all guardrails.
	strictestMaxFallbackDuration *time.Duration
}

func (v *spotPolicyViolations) add(msg string) {
	if !v.seen[msg] {
		v.seen[msg] = true
		v.violations = append(v.violations, msg)
	}
}

func (v *spotPolicyViolations) checkPlacementConstraints(placement []workloadsv1alpha1.PluginConstraint, reversionAction gkev1.ReversionAction) {
	for _, c := range placement {
		if c.Name != gkev1.PluginNameGKESpotPlacement || c.Parameters == nil || len(c.Parameters.Raw) == 0 {
			continue
		}

		params, err := utils.ParseGKESpotGuardrailParameters(c.Parameters.Raw)
		if err != nil {
			v.add(fmt.Sprintf("invalid %s parameters: %v", gkev1.PluginNameGKESpotPlacement, err))
			continue
		}

		switch params.EnforcementMode {
		case "", gkev1.AllowedEnforcementMode, gkev1.RequiredEnforcementMode:
		case gkev1.ForbiddenEnforcementMode:
			v.add("GKESpotPlacementPolicy is not allowed when guardrail enforcementMode is Forbidden")
		default:
			// Fail closed rather than treating an unknown mode as Allowed.
			v.add(fmt.Sprintf("guardrail has invalid enforcementMode %q: must be one of Allowed, Required, Forbidden", params.EnforcementMode))
		}

		v.checkReversionConstraints(params.Reversion, reversionAction)
	}
}

func (v *spotPolicyViolations) checkReversionConstraints(constraints *gkev1.GKESpotReversionConstraints, reversionAction gkev1.ReversionAction) {
	if constraints == nil {
		return
	}

	if required := constraints.RequiredReversionAction; required != nil && reversionAction != *required {
		v.add(fmt.Sprintf("reversion action %s does not match guardrail requiredReversionAction %s", reversionAction, *required))
	}

	if constraints.MaxFallbackDuration == nil {
		return
	}

	maxDuration := constraints.MaxFallbackDuration.Duration
	if maxDuration < 0 {
		// Fail closed on malformed guardrail parameters that bypassed admission.
		v.add(fmt.Sprintf("guardrail has invalid reversion.maxFallbackDuration %s: must be non-negative", maxDuration))
		return
	}

	if reversionAction == gkev1.NoneReversionAction {
		v.add("reversion action cannot be None when guardrail specifies maxFallbackDuration")
	}

	if v.strictestMaxFallbackDuration == nil || maxDuration < *v.strictestMaxFallbackDuration {
		v.strictestMaxFallbackDuration = &maxDuration
	}
}
