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
	"cmp"
	"context"
	"fmt"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	workloadsv1alpha1 "sigs.k8s.io/workload-class/api/v1alpha1"

	gkev1 "github.com/gke-labs/workload-class/api/v1"
	"github.com/gke-labs/workload-class/internal/utils"
)

const (
	fallbackActiveMsg = "One or more Spot-targeted Pods are running on On-Demand fallback nodes"
	spotTargetMetMsg  = "No Spot-targeted Pods are running on On-Demand fallback nodes"
	scaledToZeroMsg   = "The workload has no active Pods"
)

// workloadPods is the classification of a WorkloadClass's active (non-terminating, non-terminal) Pods by
// placement.
type workloadPods struct {
	// active is the number of active Pods selected by the WorkloadClass, including unscheduled ones.
	active int
	// spot is the number of Pods scheduled on Spot nodes.
	spot int
	// pendingSpot is the number of unscheduled Spot-targeted Pods. They are waiting for Spot capacity and
	// count as Spot for ratio purposes (as the Pod placement webhook does), so a scale-up doesn't look like a
	// Spot deficit.
	pendingSpot int
	// fallback holds the Spot-targeted Pods scheduled on non-Spot nodes: the Pods that have fallen back to
	// On-Demand and are candidates for reversion.
	fallback []corev1.Pod
	// terminatingFallback is the number of Spot-targeted Pods on known non-Spot, non-reservation nodes that are
	// terminating (e.g. evicted by Spot reversion). They are not active, but their replacements will target Spot.
	terminatingFallback int
}

// desiredFallbackCondition computes the InFallback condition the WorkloadClass should have. It returns nil when the
// condition should be absent.
//
// The workload is in fallback when any Spot-targeted Pod (one carrying the Spot nodeSelector or toleration) is
// running on a non-Spot node. Pods placed on On-Demand on purpose (Type OnDemand, or to meet a SpotRatio below
// 100%) carry no Spot targeting, and unscheduled Pods are ignored, so scale-ups and rollouts don't register as
// fallback.
//
//   - Not applicable (no Spot targeting or FallbackAction is not FallbackToOnDemand): absent.
//   - In fallback: InFallback=True.
//   - Not in fallback: InFallback=False, except with reversion None, where InFallback=True is latched (so the
//     Pod placement webhook keeps new Pods on On-Demand) until the workload scales down to zero Pods. The latched
//     condition keeps its reason, message, and LastTransitionTime, but its ObservedGeneration is kept current.
func desiredFallbackCondition(wc *workloadsv1alpha1.WorkloadClass, pods workloadPods, reversion gkev1.ReversionAction) *metav1.Condition {
	if !tracksFallback(wc) {
		return nil
	}

	c := &metav1.Condition{Type: workloadsv1alpha1.ConditionTypeInFallback, ObservedGeneration: wc.Generation}
	existing := meta.FindStatusCondition(wc.Status.Conditions, workloadsv1alpha1.ConditionTypeInFallback)
	latched := existing != nil && existing.Status == metav1.ConditionTrue

	switch {
	case len(pods.fallback) > 0:
		c.Status, c.Reason, c.Message = metav1.ConditionTrue, workloadsv1alpha1.ReasonFallbackActive, fallbackActiveMsg
	case latched && reversion == gkev1.NoneReversionAction && pods.active > 0:
		c.Status, c.Reason, c.Message = existing.Status, existing.Reason, existing.Message
	case pods.active == 0:
		c.Status, c.Reason, c.Message = metav1.ConditionFalse, workloadsv1alpha1.ReasonSpotTargetMet, scaledToZeroMsg
	default:
		c.Status, c.Reason, c.Message = metav1.ConditionFalse, workloadsv1alpha1.ReasonSpotTargetMet, spotTargetMetMsg
	}
	return c
}

// reconcileFallbackState computes and persists the InFallback condition for the WorkloadClass. policy is the
// WorkloadClass's attached, validated GKESpotPlacementPolicy, or nil when it references none. It returns the
// classification of the WorkloadClass's Pods so later steps (reversion) can reuse it.
func (r *GKESpotPlacementReconciler) reconcileFallbackState(ctx context.Context, wc *workloadsv1alpha1.WorkloadClass, policy *gkev1.GKESpotPlacementPolicy) (workloadPods, error) {
	var pods workloadPods
	if tracksFallback(wc) {
		var err error
		pods, err = r.classifyWorkloadPods(ctx, wc, fallbackReservationOf(policy))
		if err != nil {
			return pods, err
		}
	}

	if err := r.setFallbackCondition(ctx, wc, desiredFallbackCondition(wc, pods, reversionActionFor(policy))); err != nil {
		return pods, err
	}
	return pods, nil
}

// clearFallbackState removes the InFallback condition, used when the WorkloadClass leaves the plugin's scope
// or is no longer validated (the Pod placement webhook doesn't act on it, so the condition would be stale).
func (r *GKESpotPlacementReconciler) clearFallbackState(ctx context.Context, wc *workloadsv1alpha1.WorkloadClass) error {
	return r.setFallbackCondition(ctx, wc, nil)
}

// setFallbackCondition persists the InFallback condition (or removes it when desired is nil) on the latest
// WorkloadClass, retrying on conflicts (re-reading through the APIReader, so retries see the latest
// resourceVersion) and touching no other status fields. wc's conditions are updated in place on success.
func (r *GKESpotPlacementReconciler) setFallbackCondition(ctx context.Context, wc *workloadsv1alpha1.WorkloadClass, desired *metav1.Condition) error {
	// UpdateWorkloadClassStatus refreshes the whole object it is given; only take the conditions back into wc, so the
	// rest of this reconcile keeps acting on the spec it read.
	latest := wc.DeepCopy()
	var changed bool
	err := utils.UpdateWorkloadClassStatus(ctx, r.Client, r.APIReader, latest, func(l *workloadsv1alpha1.WorkloadClass) bool {
		if l.UID != wc.UID || l.Generation != wc.Generation || !l.DeletionTimestamp.IsZero() ||
			(desired != nil && !isReady(l)) {
			return false
		}
		if desired == nil {
			changed = meta.RemoveStatusCondition(&l.Status.Conditions, workloadsv1alpha1.ConditionTypeInFallback)
		} else {
			changed = meta.SetStatusCondition(&l.Status.Conditions, *desired)
		}
		return changed
	})
	if err != nil {
		if apierrors.IsNotFound(err) {
			wc.Status.Conditions = nil
			return nil
		}
		return err
	}
	if latest.UID != wc.UID || latest.Generation != wc.Generation || !latest.DeletionTimestamp.IsZero() {
		// Abort reversion on the now-stale Pod classification. The watch enqueues the new generation.
		wc.Status.Conditions = nil
		return nil
	}
	wc.Status.Conditions = latest.Status.Conditions
	if changed {
		logf.FromContext(ctx).Info("Updated Spot fallback state", "inFallback", conditionStatus(desired))
	}
	return nil
}

func conditionStatus(c *metav1.Condition) string {
	if c == nil {
		return "<removed>"
	}
	return string(c.Status)
}

// referencedPolicyState describes the GKESpotPlacementPolicy referenced by a WorkloadClass, as seen by
// GKESpotPlacementReconciler (see referencedPolicy).
type referencedPolicyState int

const (
	// policyUsable means the WorkloadClass references an attached policy that is validated for its current generation.
	policyUsable referencedPolicyState = iota
	// policyUnusable means the referenced policy is missing, being deleted, or failed validation for its current
	// generation. The policy controller is about to detach the WorkloadClass, so its runtime state is dropped.
	policyUnusable
	// policyPending means the referenced policy has not been validated for its current generation yet (e.g. right
	// after an edit). This is transient, so the runtime state is left untouched until it is validated.
	policyPending
)

// referencedPolicy returns the GKESpotPlacementPolicy the WorkloadClass references and its state. The policy is only
// returned when the state is policyUsable.
//
// This reconciler watches GKESpotPlacementPolicies directly, in parallel with GKESpotPlacementPolicyReconciler, so it
// can observe a policy that was deleted or edited before the policy controller has (re)validated it and updated the
// WorkloadClass. Like the Pod placement webhook, it only trusts a policy that is not being deleted and is Validated
// for its current generation.
func (r *GKESpotPlacementReconciler) referencedPolicy(ctx context.Context, wc *workloadsv1alpha1.WorkloadClass) (*gkev1.GKESpotPlacementPolicy, referencedPolicyState, error) {
	ref := wc.Spec.InfrastructureProfileRef
	if !utils.ReferencesGKESpotPlacementPolicy(ref) ||
		!meta.IsStatusConditionTrue(wc.Status.Conditions, workloadsv1alpha1.ConditionTypePlacementPluginAttached) {
		return nil, policyUnusable, nil
	}

	policy := &gkev1.GKESpotPlacementPolicy{}
	if err := r.Get(ctx, types.NamespacedName{Name: ref.Name}, policy); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, policyUnusable, nil
		}
		return nil, policyUnusable, fmt.Errorf("failed to get GKESpotPlacementPolicy %s: %w", ref.Name, err)
	}
	if !policy.DeletionTimestamp.IsZero() {
		return nil, policyUnusable, nil
	}

	validated := meta.FindStatusCondition(policy.Status.Conditions, workloadsv1alpha1.ConditionTypeValidated)
	switch {
	case validated == nil || (policy.Generation > 0 && validated.ObservedGeneration != policy.Generation):
		return nil, policyPending, nil
	case validated.Status != metav1.ConditionTrue:
		return nil, policyUnusable, nil
	}
	return policy, policyUsable, nil
}

// policyValidatedChanged reports whether the Validated condition of a GKESpotPlacementPolicy changed status or was
// observed for a different generation, so a policy edit is reconciled again once the policy controller validates it.
func policyValidatedChanged(oldObj, newObj client.Object) bool {
	oldPolicy, okOld := oldObj.(*gkev1.GKESpotPlacementPolicy)
	newPolicy, okNew := newObj.(*gkev1.GKESpotPlacementPolicy)
	if !okOld || !okNew {
		return false
	}
	oldCond := meta.FindStatusCondition(oldPolicy.Status.Conditions, workloadsv1alpha1.ConditionTypeValidated)
	newCond := meta.FindStatusCondition(newPolicy.Status.Conditions, workloadsv1alpha1.ConditionTypeValidated)
	if oldCond == nil || newCond == nil {
		return (oldCond == nil) != (newCond == nil)
	}
	return oldCond.Status != newCond.Status || oldCond.ObservedGeneration != newCond.ObservedGeneration
}

// gkeSpotPlacementPolicyPredicate passes GKESpotPlacementPolicy events that can change how this reconciler treats
// the WorkloadClasses referencing the policy: spec changes, deletion starting, and Validated condition changes.
func gkeSpotPlacementPolicyPredicate() predicate.Predicate {
	return predicate.Or(
		predicate.GenerationChangedPredicate{},
		predicate.Funcs{
			CreateFunc:  func(event.CreateEvent) bool { return false },
			DeleteFunc:  func(event.DeleteEvent) bool { return false },
			GenericFunc: func(event.GenericEvent) bool { return false },
			UpdateFunc: func(e event.UpdateEvent) bool {
				if e.ObjectOld == nil || e.ObjectNew == nil {
					return false
				}
				return e.ObjectOld.GetDeletionTimestamp().IsZero() != e.ObjectNew.GetDeletionTimestamp().IsZero() ||
					policyValidatedChanged(e.ObjectOld, e.ObjectNew)
			},
		},
	)
}

// fallbackReservationOf returns the policy's FallbackReservation, or nil when policy is nil.
func fallbackReservationOf(policy *gkev1.GKESpotPlacementPolicy) *gkev1.FallbackReservationPolicy {
	if policy == nil {
		return nil
	}
	return policy.Spec.FallbackReservation
}

// reversionActionFor returns the effective reversion action for a policy: the policy's action, defaulting to
// None when unset. Without an attached policy there is no reversion configuration, and reversion is treated
// as Lazy (matching the Pod placement webhook).
func reversionActionFor(policy *gkev1.GKESpotPlacementPolicy) gkev1.ReversionAction {
	if policy == nil {
		return gkev1.LazyReversionAction
	}
	if policy.Spec.Reversion.Action == "" {
		return gkev1.NoneReversionAction
	}
	return policy.Spec.Reversion.Action
}

// nodeClass is the classification of a Pod's node by classifyWorkloadPods.
type nodeClass struct {
	// known is whether the node exists in the cache.
	known bool
	// spot is whether the node is a GKE Spot node.
	spot bool
	// reserved is whether the node belongs to the policy's prepaid FallbackReservation.
	reserved bool
}

// nodeClassifier returns a function classifying nodes by name, caching each node's classification for the lifetime of
// the returned function (one reconcile). Each node is classified from a single read, so a node that enters the cache
// mid-reconcile cannot be seen as known without also being seen as Spot or reserved. A node missing from the cache is
// classified as unknown; other read errors are returned.
func (r *GKESpotPlacementReconciler) nodeClassifier(ctx context.Context, res *gkev1.FallbackReservationPolicy) func(name string) (nodeClass, error) {
	classes := map[string]nodeClass{}
	return func(name string) (nodeClass, error) {
		if c, ok := classes[name]; ok {
			return c, nil
		}
		node := &corev1.Node{}
		var c nodeClass
		if err := r.Get(ctx, types.NamespacedName{Name: name}, node); err != nil {
			if !apierrors.IsNotFound(err) {
				return nodeClass{}, fmt.Errorf("failed to get Node %s: %w", name, err)
			}
		} else {
			c = nodeClass{known: true, spot: utils.IsSpotNode(node), reserved: utils.IsMatchingReservationNode(node, res)}
		}
		classes[name] = c
		return c, nil
	}
}

// classifyWorkloadPods splits the active Pods governed by the WorkloadClass (see utils.GovernedPods) by placement.
// Each Pod is only counted for its best-matching WorkloadClass, matching the Pod placement webhook and the Pod watch
// mapper. Pods running on nodes matching the policy's prepaid FallbackReservation (res) are not added to fallback so
// Active/forced Spot reversion does not disrupt prepaid reserved capacity.
//
// A Spot-targeted Pod only counts as fallback when its node is known to be a non-Spot node. If the node is not in the
// cache (a preempted Spot node deleted before its Pods terminate, or a new Spot node the informer has not observed
// yet), the Pod is counted as pending Spot, as the Pod placement webhook does, rather than latching InFallback.
func (r *GKESpotPlacementReconciler) classifyWorkloadPods(ctx context.Context, wc *workloadsv1alpha1.WorkloadClass, res *gkev1.FallbackReservationPolicy) (workloadPods, error) {
	var result workloadPods

	pods, err := utils.GovernedPods(ctx, r.Client, wc)
	if err != nil {
		return result, err
	}

	classifyNode := r.nodeClassifier(ctx, res)
	for i := range pods {
		pod := &pods[i]
		if !utils.IsPodActive(pod) {
			terminating, err := isTerminatingFallbackPod(pod, classifyNode)
			if err != nil {
				return result, err
			}
			if terminating {
				result.terminatingFallback++
			}
			continue
		}
		result.active++
		targeted := utils.IsPodTargetedForSpot(pod)
		if pod.Spec.NodeName == "" {
			if targeted {
				result.pendingSpot++
			}
			continue
		}

		node, err := classifyNode(pod.Spec.NodeName)
		if err != nil {
			return result, err
		}
		switch {
		case node.spot:
			result.spot++
		case node.reserved:
			// Prepaid reservation capacity: not counted as On-Demand fallback and skipped by Spot reversion.
		case targeted && !node.known:
			result.pendingSpot++
		case targeted:
			result.fallback = append(result.fallback, *pod)
		}
	}
	// Oldest fallback Pods first (breaking ties by name), so reversion is deterministic and evicts the
	// longest-running fallback first.
	slices.SortFunc(result.fallback, func(a, b corev1.Pod) int {
		return cmp.Or(
			podFallbackStartTime(&a).Compare(podFallbackStartTime(&b)),
			cmp.Compare(a.Name, b.Name),
		)
	})
	return result, nil
}

// podFallbackStartTime approximates when the Pod started running on its (On-Demand) node: its start time,
// else when it was scheduled, else its creation time.
func podFallbackStartTime(pod *corev1.Pod) time.Time {
	if pod.Status.StartTime != nil && !pod.Status.StartTime.IsZero() {
		return pod.Status.StartTime.Time
	}
	for _, cond := range pod.Status.Conditions {
		if cond.Type == corev1.PodScheduled && cond.Status == corev1.ConditionTrue && !cond.LastTransitionTime.IsZero() {
			return cond.LastTransitionTime.Time
		}
	}
	return pod.CreationTimestamp.Time
}

// isTerminatingFallbackPod reports whether the Pod is a terminating (not yet terminal) Spot-targeted Pod scheduled on
// a known non-Spot, non-reservation node, classified like the active Pods (see classifyWorkloadPods). A terminating Pod
// on a node missing from the cache (e.g. a deleted Spot node) is not counted.
func isTerminatingFallbackPod(pod *corev1.Pod, classifyNode func(name string) (nodeClass, error)) (bool, error) {
	if pod.DeletionTimestamp.IsZero() ||
		pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed ||
		pod.Spec.NodeName == "" || !utils.IsPodTargetedForSpot(pod) {
		return false, nil
	}
	node, err := classifyNode(pod.Spec.NodeName)
	if err != nil {
		return false, err
	}
	return node.known && !node.spot && !node.reserved, nil
}
