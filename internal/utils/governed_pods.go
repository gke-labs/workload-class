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
	"context"
	"fmt"
	"slices"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"sigs.k8s.io/controller-runtime/pkg/client"

	workloadsv1alpha1 "sigs.k8s.io/workload-class/api/v1alpha1"
)

// BestMatchWorkloadClass returns the namespace-enforced class or, when none is
// enforced, the oldest matching class. It returns nil if no class applies.
func BestMatchWorkloadClass(ctx context.Context, c client.Reader, pod *corev1.Pod) (*workloadsv1alpha1.WorkloadClass, error) {
	enforcedWC, enforced, err := NamespaceEnforcedWorkloadClass(ctx, c, pod.Namespace)
	if err != nil {
		return nil, err
	}
	if enforced {
		return enforcedWC, nil
	}
	wcs := &workloadsv1alpha1.WorkloadClassList{}
	if err := c.List(ctx, wcs, client.InNamespace(pod.Namespace)); err != nil {
		return nil, fmt.Errorf("failed to list WorkloadClasses: %w", err)
	}
	return SelectorBestMatch(pod, wcs.Items), nil
}

// GovernedPods returns the Pods in the WorkloadClass namespace whose best match is the WorkloadClass (see
// BestMatchWorkloadClass), including inactive Pods.
//
// If the Namespace enforces a WorkloadClass, every Pod in it is governed by the enforced WorkloadClass and no other.
// Otherwise, the Pods selected by the PodSelector are listed (a nil PodSelector selects no Pods) and those governed
// by an older overlapping WorkloadClass are dropped. wc itself is always a candidate, even if the cache has not
// observed it yet.
func GovernedPods(ctx context.Context, c client.Reader, wc *workloadsv1alpha1.WorkloadClass) ([]corev1.Pod, error) {
	enforcedWC, enforced, err := NamespaceEnforcedWorkloadClass(ctx, c, wc.Namespace)
	if err != nil {
		return nil, err
	}

	selector := labels.Everything()
	if enforced {
		if enforcedWC == nil || enforcedWC.Name != wc.Name {
			return nil, nil
		}
	} else {
		if wc.Spec.PodSelector == nil {
			return nil, nil
		}
		if selector, err = metav1.LabelSelectorAsSelector(wc.Spec.PodSelector); err != nil {
			return nil, fmt.Errorf("invalid podSelector: %w", err)
		}
	}

	pods := &corev1.PodList{}
	if err := c.List(ctx, pods, client.InNamespace(wc.Namespace), client.MatchingLabelsSelector{Selector: selector}); err != nil {
		return nil, fmt.Errorf("failed to list Pods: %w", err)
	}
	if enforced || len(pods.Items) == 0 {
		return pods.Items, nil
	}

	workloadClasses := &workloadsv1alpha1.WorkloadClassList{}
	if err := c.List(ctx, workloadClasses, client.InNamespace(wc.Namespace)); err != nil {
		return nil, fmt.Errorf("failed to list WorkloadClasses: %w", err)
	}
	candidates := slices.DeleteFunc(workloadClasses.Items, func(other workloadsv1alpha1.WorkloadClass) bool {
		return other.Name == wc.Name
	})
	candidates = append(candidates, *wc)
	return slices.DeleteFunc(pods.Items, func(pod corev1.Pod) bool {
		bestMatch := SelectorBestMatch(&pod, candidates)
		return bestMatch == nil || bestMatch.Name != wc.Name
	}), nil
}
