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
	"errors"
	"fmt"
	"slices"
	"strings"

	"k8s.io/apimachinery/pkg/util/intstr"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	workloadsv1alpha1 "sigs.k8s.io/workload-class/api/v1alpha1"

	gkev1 "github.com/gke-labs/workload-class/api/v1"
	"github.com/gke-labs/workload-class/internal/utils"
)

// validateCapacityStrategy validates WorkloadClass.Spec.CapacityStrategy against the aggregated
// capacity constraints across all WorkloadClassGuardrails.
//
// It aggregates the most restrictive constraints (EnforcementMode, MinSpotRatio, and whether
// fallback to OnDemand is allowed) and checks:
//   - If CapacityStrategy is omitted (nil), validation fails when EnforcementMode is Required.
//   - When EnforcementMode is Required, CapacityStrategy.Type must be Spot and SpotRatio cannot be 0%.
//   - When EnforcementMode is Forbidden, CapacityStrategy.Type cannot be Spot.
//   - SpotRatio must be greater than or equal to the guardrail MinSpotRatio.
//   - When CapacityStrategy.Type is Spot, Action cannot be FallbackToOnDemand when guardrails
//     disallow fallback to OnDemand (Action is ignored when Type is OnDemand).
func validateCapacityStrategy(ctx context.Context, wc *workloadsv1alpha1.WorkloadClass, guardrails []workloadsv1alpha1.WorkloadClassGuardrail) []string {
	if len(guardrails) == 0 {
		return nil
	}

	var violations []string
	enforcementMode, minSpotRatioPct, allowFallback, err := guardrailCapacityConstraints(ctx, guardrails)
	if err != nil {
		violations = append(violations, fmt.Sprintf("failed to parse guardrail parameters: %v", err))
	}

	if wc.Spec.CapacityStrategy == nil {
		if enforcementMode == gkev1.RequiredEnforcementMode {
			violations = append(violations, "capacityStrategy is required when guardrail enforcementMode is Required")
		}
		return violations
	}

	cs := wc.Spec.CapacityStrategy

	csType := cs.Type
	if csType == "" {
		csType = workloadsv1alpha1.SpotPlacementTypeSpot
	}

	spotRatio := 100
	spotRatioValid := true
	if csType == workloadsv1alpha1.SpotPlacementTypeOnDemand {
		spotRatio = 0
	} else if cs.SpotRatio != "" {
		parsed, err := utils.ParsePercentage(cs.SpotRatio)
		if err != nil {
			violations = append(violations, fmt.Sprintf("invalid spotRatio %q: %v", cs.SpotRatio, err))
			spotRatioValid = false
		} else {
			spotRatio = parsed
		}
	}

	fallbackAction := cs.Action
	if fallbackAction == "" {
		fallbackAction = workloadsv1alpha1.FallbackActionFail
	}

	switch enforcementMode {
	case gkev1.RequiredEnforcementMode:
		if csType != workloadsv1alpha1.SpotPlacementTypeSpot {
			violations = append(violations, fmt.Sprintf("capacityStrategy type %s is not allowed when guardrail enforcementMode is Required", csType))
		} else if spotRatioValid && spotRatio == 0 {
			violations = append(violations, "spotRatio cannot be 0% when guardrail enforcementMode is Required")
		}
	case gkev1.ForbiddenEnforcementMode:
		if csType == workloadsv1alpha1.SpotPlacementTypeSpot {
			violations = append(violations, fmt.Sprintf("capacityStrategy type %s is not allowed when guardrail enforcementMode is Forbidden", csType))
		}
	}

	if csType == workloadsv1alpha1.SpotPlacementTypeSpot && spotRatioValid && minSpotRatioPct > 0 && spotRatio < minSpotRatioPct {
		violations = append(violations, fmt.Sprintf("spotRatio %d%% is less than guardrail minSpotRatio %d%%", spotRatio, minSpotRatioPct))
	}

	if csType == workloadsv1alpha1.SpotPlacementTypeSpot && !allowFallback && fallbackAction == workloadsv1alpha1.FallbackActionFallbackToOnDemand {
		violations = append(violations, "fallback action FallbackToOnDemand is not allowed when guardrail disallows fallback to OnDemand")
	}

	return violations
}

// guardrailCapacityConstraints returns the most restrictive capacity strategy constraints from all WorkloadClassGuardrails.
// Capacity strategy constraints are: EnforcementMode, MinSpotRatio (as an integer percentage), and AllowFallbackToOnDemand.
// If there are no guardrails, default least-restrictive constraints (Allowed, 0, true) are returned.
func guardrailCapacityConstraints(ctx context.Context, guardrails []workloadsv1alpha1.WorkloadClassGuardrail) (gkev1.EnforcementMode, int, bool, error) {
	log := logf.FromContext(ctx)

	enforcementMode := gkev1.AllowedEnforcementMode
	minSpotRatioPct := 0
	allowFallback := true

	if len(guardrails) == 0 {
		log.Info("WorkloadClassGuardrailList is empty, returning default CapacityStrategy constraints")
		return enforcementMode, minSpotRatioPct, allowFallback, nil
	}

	var msgs []string
	for _, g := range guardrails {
		msgs = append(msgs, applyPlacementCapacityConstraints(ctx, g.Name, g.Spec.Constraints.Placement, &enforcementMode, &minSpotRatioPct, &allowFallback)...)
	}
	if len(msgs) == 0 {
		return enforcementMode, minSpotRatioPct, allowFallback, nil
	}

	// Guardrails come from the informer cache in no particular order. Sort and deduplicate the messages so that the
	// resulting PlacementValidated message is stable across reconciles.
	slices.Sort(msgs)
	return enforcementMode, minSpotRatioPct, allowFallback, errors.New(strings.Join(slices.Compact(msgs), "; "))
}

// applyPlacementCapacityConstraints inspects the placement plugin constraints of a single WorkloadClassGuardrail,
// decodes any gke-spot-placement parameters, and updates the effective capacity constraints in-place to reflect
// the most restrictive settings seen so far:
//   - enforcementMode precedence: Forbidden > Required > Allowed
//   - minSpotRatioPct: highest minimum spot percentage (0 if enforcementMode is Forbidden)
//   - allowFallback: set to false if AllowFallbackToOnDemand is false or MaxFallbackRatio is 0 / "0%"
//
// It returns a message for each invalid parameter. The messages do not name the guardrail, because they are surfaced
// in the status of namespaced WorkloadClasses; the guardrail name is logged instead.
func applyPlacementCapacityConstraints(ctx context.Context, guardrailName string, placement []workloadsv1alpha1.PluginConstraint, enforcementMode *gkev1.EnforcementMode, minSpotRatioPct *int, allowFallback *bool) []string {
	log := logf.FromContext(ctx).WithValues("guardrail", guardrailName)

	var msgs []string
	for _, c := range placement {
		if c.Name != gkev1.PluginNameGKESpotPlacement || c.Parameters == nil || len(c.Parameters.Raw) == 0 {
			continue
		}

		params, err := utils.ParseGKESpotGuardrailParameters(c.Parameters.Raw)
		if err != nil {
			log.Error(err, "Failed to decode GKESpotGuardrailParameters")
			msgs = append(msgs, fmt.Sprintf("invalid %s parameters: %v", gkev1.PluginNameGKESpotPlacement, err))
			continue
		}

		switch params.EnforcementMode {
		case "", gkev1.AllowedEnforcementMode:
		case gkev1.ForbiddenEnforcementMode:
			*enforcementMode = gkev1.ForbiddenEnforcementMode
			*minSpotRatioPct = 0
		case gkev1.RequiredEnforcementMode:
			if *enforcementMode != gkev1.ForbiddenEnforcementMode {
				*enforcementMode = gkev1.RequiredEnforcementMode
			}
		default:
			// Fail closed rather than treating an unknown mode as Allowed.
			log.Info("Invalid GKESpotGuardrailParameters enforcementMode", "enforcementMode", params.EnforcementMode)
			msgs = append(msgs, fmt.Sprintf("guardrail has invalid enforcementMode %q: must be one of Allowed, Required, Forbidden", params.EnforcementMode))
		}

		if params.MinSpotRatio != nil {
			if parsed, err := utils.ParsePercentage(*params.MinSpotRatio); err != nil {
				log.Error(err, "Failed to parse GKESpotGuardrailParameters minSpotRatio")
				msgs = append(msgs, fmt.Sprintf("guardrail has invalid minSpotRatio %q: %v", *params.MinSpotRatio, err))
			} else if *enforcementMode != gkev1.ForbiddenEnforcementMode && parsed > *minSpotRatioPct {
				*minSpotRatioPct = parsed
			}
		}

		if params.Fallback != nil {
			if params.Fallback.AllowFallbackToOnDemand != nil && !*params.Fallback.AllowFallbackToOnDemand {
				*allowFallback = false
			}
			if mfr := params.Fallback.MaxFallbackRatio; mfr != nil {
				zero, err := maxFallbackRatioIsZero(*mfr)
				if err != nil {
					log.Error(err, "Failed to parse GKESpotGuardrailParameters fallback.maxFallbackRatio")
					msgs = append(msgs, fmt.Sprintf("guardrail has invalid fallback.maxFallbackRatio %q: %v", mfr.String(), err))
				} else if zero {
					*allowFallback = false
				}
			}
		}
	}

	return msgs
}

// maxFallbackRatioIsZero reports whether a guardrail fallback.maxFallbackRatio allows no Pods on fallback. It must be
// a non-negative integer or an integer percentage between "0%" and "100%".
func maxFallbackRatioIsZero(mfr intstr.IntOrString) (bool, error) {
	if mfr.Type == intstr.Int {
		if mfr.IntVal < 0 {
			return false, errors.New("must be non-negative")
		}
		return mfr.IntVal == 0, nil
	}
	pct, err := utils.ParsePercentage(mfr.StrVal)
	if err != nil {
		return false, err
	}
	return pct == 0, nil
}
