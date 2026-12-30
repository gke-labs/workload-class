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
	gkev1 "github.com/gke-labs/workload-class/api/v1"
	workloadsv1alpha1 "sigs.k8s.io/workload-class/api/v1alpha1"
)

// ReferencesGKESpotPlacementPolicy reports whether the InfrastructureProfileReference points at a
// GKESpotPlacementPolicy. An omitted group defaults to the upstream group, not workloads.gke.io.
func ReferencesGKESpotPlacementPolicy(ref *workloadsv1alpha1.InfrastructureProfileReference) bool {
	return ref != nil &&
		ref.Kind == gkev1.GKESpotPlacementPolicyKind &&
		ref.Group == gkev1.GroupVersion.Group
}

// TargetsSpot reports whether the WorkloadClass places any Pods on Spot capacity: it has a CapacityStrategy
// whose Type is Spot (or unset, which defaults to Spot) and whose SpotRatio is above 0%.
func TargetsSpot(wc *workloadsv1alpha1.WorkloadClass) bool {
	if wc == nil || wc.Spec.CapacityStrategy == nil {
		return false
	}
	cs := wc.Spec.CapacityStrategy
	if cs.Type != "" && cs.Type != workloadsv1alpha1.SpotPlacementTypeSpot {
		return false
	}
	ratio, err := SpotRatioPercent(cs.SpotRatio)
	return err == nil && ratio > 0
}

// IsGKESpotManaged reports whether the class has both a capacity strategy and
// an explicit GKE Spot profile. A strategy alone does not opt in to this plugin.
func IsGKESpotManaged(wc *workloadsv1alpha1.WorkloadClass) bool {
	return wc != nil && wc.Spec.CapacityStrategy != nil && ReferencesGKESpotPlacementPolicy(wc.Spec.InfrastructureProfileRef)
}
