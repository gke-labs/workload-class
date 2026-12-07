/*
Copyright 2026.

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
	"maps"
	"os"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	workloadsv1 "github.com/gke-labs/workload-class/api/v1"
	"github.com/gke-labs/workload-class/internal/utils"
)

// WorkloadClassReconciler reconciles a WorkloadClass object
type WorkloadClassReconciler struct {
	client.Client
	// APIReader bypasses the informer cache for conflict-retry reads (e.g. mgr.GetAPIReader()).
	// Falls back to Client when nil.
	APIReader client.Reader
	Scheme    *runtime.Scheme
	Recorder  events.EventRecorder

	// LeaseTracker holds Per-Pod PDB lease requests from the disruption webhook. The reconciler watches its
	// event channel and applies the pending leases of a WorkloadClass when reconciling it. If nil, no leases
	// are applied.
	LeaseTracker *utils.PendingLeaseTracker

	// VPAInstalled reports whether the VerticalPodAutoscaler is installed. When it isn't, the
	// ResourceManagementValidated condition of a WorkloadClass that enables rightsizing says that rightsizing is not
	// applied, and a VPANotInstalled event is recorded. It never changes the condition's status.
	VPAInstalled bool
}

// +kubebuilder:rbac:groups=workloads.gke.io,resources=workloadclasses,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=workloads.gke.io,resources=workloadclasses/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=workloads.gke.io,resources=workloadclasses/finalizers,verbs=update
// +kubebuilder:rbac:groups=workloads.gke.io,resources=workloadclassguardrails,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=pods,verbs=get;list;watch;update;patch
// +kubebuilder:rbac:groups="",resources=namespaces,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=events,verbs=create;patch
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch
// +kubebuilder:rbac:groups=policy,resources=poddisruptionbudgets,verbs=get;list;watch;create;update;patch;delete

// Reconcile is part of the main kubernetes reconciliation loop.
func (r *WorkloadClassReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	wc := &workloadsv1.WorkloadClass{}
	if err := r.Get(ctx, req.NamespacedName, wc); err != nil {
		if apierrors.IsNotFound(err) {
			// Discard any lease requests for a deleted WorkloadClass.
			r.LeaseTracker.Drain(req.NamespacedName)
		}
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	if !wc.DeletionTimestamp.IsZero() {
		if err := r.restoreSafeToEvictOnDelete(ctx, wc); err != nil {
			log.Error(err, "Failed to restore safe-to-evict annotations on deletion")
			return ctrl.Result{}, err
		}
		r.LeaseTracker.Drain(req.NamespacedName)
		return ctrl.Result{}, nil
	}

	// 1.1 Fetch Guardrails and the other WorkloadClasses whose PodSelector overlaps, and validate
	guardrails := &workloadsv1.WorkloadClassGuardrailList{}
	if err := r.List(ctx, guardrails); err != nil {
		log.Error(err, "Failed to list WorkloadClassGuardrails")
		return ctrl.Result{}, err
	}
	hasGuardrails := len(guardrails.Items) > 0

	overlapping, err := r.overlappingWorkloadClasses(ctx, wc)
	if err != nil {
		log.Error(err, "Failed to validate PodSelector against other WorkloadClasses")
		return ctrl.Result{}, err
	}

	baseValidationCond := validatedCondition(ctx, wc, guardrails, overlapping)
	disruptionCond := disruptionValidatedCondition(wc, guardrails, overlapping)
	// The resource management pillar is validated independently of the disruption and placement pillars, so a
	// resource management error never drops disruption protection or disables valid placement configuration.
	resourceManagementCond := resourceManagementValidatedCondition(wc, guardrails, overlapping, r.VPAInstalled)

	// 1.2 Advance status.lastDisruptionTime monotonically from the oldest active governed Pod's
	// CreationTimestamp before calculating readiness. Requiring every active governed Pod to be
	// newer than the current baseline prevents a single-Pod eviction during an Overdue drain or
	// upgrade from resetting Overdue and closing the remaining Pods' Per-Pod PDBs.
	nextLastDisruption, matchedPods, hasMatchedPods, err := r.nextLastDisruptionTime(ctx, wc, &disruptionCond)
	if err != nil {
		log.Error(err, "Failed to list governed Pods for LastDisruptionTime calculation")
		return ctrl.Result{}, err
	}

	// 2. Calculate Readiness (cluster-wide guardrail EmergencyOverride immediately opens maintenance readiness)
	var (
		readiness     workloadsv1.MaintenanceReadiness
		nextReconcile time.Duration
	)
	if utils.HasGuardrailEmergencyOverride(guardrails.Items) {
		readiness = workloadsv1.ReadinessReady
	} else {
		readiness, nextReconcile, err = r.calculateReadinessWithPods(ctx, wc, matchedPods, hasMatchedPods)
		if err != nil {
			log.Error(err, "Failed to calculate readiness")
			return ctrl.Result{}, err
		}
	}

	// 2.5 Compute Pod governance observability (MatchedPods and ShadowedByUserPDB) before updating status.
	// Defer PDB list failures to Step 4 so they do not block Step 5 safe-to-evict restoration.
	snap, err := r.snapshotPodGovernance(ctx, wc)
	if err != nil {
		return ctrl.Result{}, err
	}

	// 3. Update Status with RetryOnConflict so concurrent condition updates from plugin controllers
	// (e.g., PlacementPluginAttached, InFallback) are preserved rather than clobbered or failing with 409.
	// If the spec generation changed concurrently, skip writing stale status and let the spec-change event requeue.
	staleGeneration := false
	becameOverdue := false
	becameShadowed := false
	resourceManagementCondChanged := false
	expectedGeneration := wc.Generation
	if err := utils.UpdateWorkloadClassStatus(ctx, r.Client, r.APIReader, wc, func(latest *workloadsv1.WorkloadClass) bool {
		becameOverdue = false
		becameShadowed = false
		resourceManagementCondChanged = false
		if latest.Generation != expectedGeneration {
			staleGeneration = true
			return false
		}
		changed := false
		cond := baseValidationCond
		latestPluginCond := placementPluginCondition(ctx, latest)
		if latestPluginCond != nil {
			changed = meta.SetStatusCondition(&latest.Status.Conditions, *latestPluginCond) || changed
			reconcileConditions(&cond, latestPluginCond)
		} else {
			changed = meta.RemoveStatusCondition(&latest.Status.Conditions, workloadsv1.ConditionTypePlacementPluginAttached) || changed
		}
		changed = meta.SetStatusCondition(&latest.Status.Conditions, disruptionCond) || changed
		if placementCond := placementValidatedCondition(ctx, latest, guardrails, latestPluginCond, overlapping); placementCond != nil {
			changed = meta.SetStatusCondition(&latest.Status.Conditions, *placementCond) || changed
		} else {
			changed = meta.RemoveStatusCondition(&latest.Status.Conditions, workloadsv1.ConditionTypePlacementValidated) || changed
		}
		resourceManagementCondChanged = setOrRemoveStatusCondition(&latest.Status.Conditions,
			workloadsv1.ConditionTypeResourceManagementValidated, resourceManagementCond)
		changed = resourceManagementCondChanged || changed
		changed = meta.SetStatusCondition(&latest.Status.Conditions, cond) || changed
		obsChanged, shadowed := applyObservabilityConditions(latest, snap)
		changed = obsChanged || changed
		becameShadowed = shadowed
		changed = applyMonotonicLastDisruptionTime(latest, nextLastDisruption) || changed
		if latest.Status.MaintenanceReadiness != readiness {
			if latest.Status.MaintenanceReadiness != workloadsv1.ReadinessOverdue && readiness == workloadsv1.ReadinessOverdue {
				becameOverdue = true
			}
			latest.Status.MaintenanceReadiness = readiness
			log.Info(fmt.Sprintf("Workload is now %s for maintenance", readiness))
			changed = true
		}
		return changed
	}); err != nil {
		return ctrl.Result{}, err
	}
	if staleGeneration {
		log.V(1).Info("WorkloadClass spec generation changed concurrently, skipping stale status update", "generation", expectedGeneration)
		return ctrl.Result{}, nil
	}
	r.recordOverdueWarning(wc, becameOverdue)
	r.recordShadowedWarning(wc, snap, becameShadowed)
	r.recordVPANotInstalled(wc, resourceManagementCondChanged)

	// 4. Reconcile the Per-Pod PDBs, applying any leases requested by the disruption webhook.
	// Leases are drained only now, so earlier failures (e.g., status update conflicts) do not discard them.
	// Per-Pod PDB protection is gated on DisruptionValidated so placement/plugin errors never drop it.
	pendingLeases := r.LeaseTracker.Drain(req.NamespacedName)
	leaseRequeue, pdbErr := r.reconcilePDBsFromSnapshot(ctx, wc, disruptionCond, hasGuardrails, pendingLeases, snap)

	// 5. Manage Cluster Autoscaler safe-to-evict annotations on governed Pods independently of PDB
	// reconciliation errors so a failing PDB cannot block restoring safe-to-evict="false".
	steErr := r.reconcileSafeToEvictAnnotations(ctx, wc, readiness, protectsPods(disruptionCond.Reason, hasGuardrails))
	if steErr != nil {
		log.Error(steErr, "Failed to reconcile safe-to-evict annotations")
	}

	if err := errors.Join(pdbErr, steErr); err != nil {
		return ctrl.Result{}, err
	}

	// Requeue at the next readiness change, or when the earliest active lease expires so its PDB is re-synced.
	return ctrl.Result{RequeueAfter: minPositiveDuration(nextReconcile, leaseRequeue)}, nil
}

// reconcilePDBs reconciles the Per-Pod PDBs (workload-<pod.Name>) of the Pods governed by the WorkloadClass.
//
// A Pod is governed by the WorkloadClass if the WorkloadClass is its best match (the namespace's enforced WorkloadClass, or the
// most specific matching WorkloadClass) and the Pod is not already covered by a user-created PDB.
//
//   - If the WorkloadClass does not protect Pods (see protectsPods), its existing PDBs are opened
//     (MaxUnavailable = 100%) rather than deleted.
//   - Pending leases from the disruption webhook are applied to the PDBs of the requested Pods.
//   - PDBs with an active lease are left untouched until the lease expires.
//   - Owned PDBs whose Pod no longer exists, is terminating or in a terminal phase, is covered by a user-created PDB,
//     or is no longer governed by any valid WorkloadClass are deleted. PDBs of Pods governed by another WorkloadClass
//     are left for that WorkloadClass to adopt.
//
// It returns the time until the earliest active lease expires, or 0 if there are none.
type podGovernanceSummary struct {
	invalidSelector bool
	matchedCount    int
	shadowedCount   int
	shadowingPDBs   []string
	governed        []*corev1.Pod
}

type podGovernanceSnapshot struct {
	owned, userPDBs []policyv1.PodDisruptionBudget
	enforcedWC      *workloadsv1.WorkloadClass
	wcs             []workloadsv1.WorkloadClass
	summary         podGovernanceSummary
	hasSummary      bool
	pdbListErr      error
	matchedCond     metav1.Condition
	shadowedCond    metav1.Condition
}

func (r *WorkloadClassReconciler) recordOverdueWarning(wc *workloadsv1.WorkloadClass, becameOverdue bool) {
	if r.Recorder == nil || !becameOverdue {
		return
	}
	r.Recorder.Eventf(
		wc,
		nil,
		corev1.EventTypeWarning,
		"OverdueForMaintenance",
		"Reconciling MaintenanceReadiness",
		"WorkloadClass exceeded maxNonDisruptionDurationDays; opening managed PodDisruptionBudgets for maintenance",
	)
}

func (r *WorkloadClassReconciler) recordShadowedWarning(wc *workloadsv1.WorkloadClass, snap podGovernanceSnapshot, becameShadowed bool) {
	if r.Recorder == nil || !becameShadowed {
		return
	}
	r.Recorder.Eventf(
		wc,
		nil,
		corev1.EventTypeWarning,
		workloadsv1.ReasonShadowedByUserPDB,
		"Reconciling PodDisruptionBudget",
		"%s",
		shadowedByUserPDBEventMessage(snap.summary.shadowedCount, snap.summary.shadowingPDBs),
	)
}

func (r *WorkloadClassReconciler) reconcilePDBsFromSnapshot(ctx context.Context, wc *workloadsv1.WorkloadClass, disruptionCond metav1.Condition, hasGuardrails bool, pendingLeases []utils.PendingLease, snap podGovernanceSnapshot) (time.Duration, error) {
	var (
		leaseRequeue time.Duration
		pdbErr       error
	)
	if snap.pdbListErr != nil {
		r.reenqueueLeases(wc, pendingLeases...)
		pdbErr = snap.pdbListErr
	} else {
		leaseRequeue, pdbErr = r.reconcilePDBsWithSnapshot(ctx, wc, disruptionCond, hasGuardrails, pendingLeases, snap.owned, snap.userPDBs, snap.enforcedWC, snap.wcs, snap.summary.governed)
	}
	if pdbErr != nil && r.Recorder != nil {
		r.Recorder.Eventf(
			wc,
			nil,
			corev1.EventTypeWarning,
			"ReconcilePDBFailed",
			"Reconciling PodDisruptionBudget",
			"Failed to reconcile PDB: %s",
			pdbErr.Error(),
		)
	}
	return leaseRequeue, pdbErr
}

func applyObservabilityConditions(latest *workloadsv1.WorkloadClass, snap podGovernanceSnapshot) (changed, becameShadowed bool) {
	if !snap.hasSummary {
		return false, false
	}
	wasShadowed := meta.IsStatusConditionTrue(latest.Status.Conditions, workloadsv1.ConditionTypeShadowedByUserPDB)
	changed = meta.SetStatusCondition(&latest.Status.Conditions, snap.matchedCond) || changed
	changed = meta.SetStatusCondition(&latest.Status.Conditions, snap.shadowedCond) || changed
	becameShadowed = !wasShadowed && snap.shadowedCond.Status == metav1.ConditionTrue
	return changed, becameShadowed
}

func (r *WorkloadClassReconciler) snapshotPodGovernance(ctx context.Context, wc *workloadsv1.WorkloadClass) (podGovernanceSnapshot, error) {
	var snap podGovernanceSnapshot
	if !wc.DeletionTimestamp.IsZero() {
		return snap, nil
	}
	snap.owned, snap.userPDBs, snap.pdbListErr = r.listNamespacePDBs(ctx, wc)
	if snap.pdbListErr != nil {
		logf.FromContext(ctx).Error(snap.pdbListErr, "Failed to list PodDisruptionBudgets")
		return snap, nil
	}
	var err error
	snap.enforcedWC, err = utils.NamespaceEnforcedWorkloadClass(ctx, r.Client, wc.Namespace)
	if err != nil {
		return snap, err
	}
	wcList := &workloadsv1.WorkloadClassList{}
	if err := r.List(ctx, wcList, client.InNamespace(wc.Namespace)); err != nil {
		return snap, fmt.Errorf("failed to list WorkloadClasses: %w", err)
	}
	snap.wcs = wcList.Items
	snap.summary, err = r.classifyClassPods(ctx, wc, snap.enforcedWC, snap.wcs, snap.userPDBs)
	if err != nil {
		return snap, err
	}
	snap.matchedCond = matchedPodsCondition(wc.Generation, snap.summary)
	snap.shadowedCond = shadowedByUserPDBCondition(wc.Generation, snap.summary)
	snap.hasSummary = true
	return snap, nil
}

func (r *WorkloadClassReconciler) listNamespacePDBs(ctx context.Context, wc *workloadsv1.WorkloadClass) (owned, userPDBs []policyv1.PodDisruptionBudget, err error) {
	pdbs := &policyv1.PodDisruptionBudgetList{}
	if err := r.List(ctx, pdbs, client.InNamespace(wc.Namespace)); err != nil {
		return nil, nil, fmt.Errorf("failed to list PodDisruptionBudgets: %w", err)
	}
	for _, pdb := range pdbs.Items {
		switch {
		case metav1.IsControlledBy(&pdb, wc):
			owned = append(owned, pdb)
		case !utils.IsWorkloadClassManagedPDB(&pdb):
			userPDBs = append(userPDBs, pdb)
		}
	}
	return owned, userPDBs, nil
}

func (r *WorkloadClassReconciler) reconcilePDBs(ctx context.Context, wc *workloadsv1.WorkloadClass, condition metav1.Condition, hasGuardrails bool, pendingLeases []utils.PendingLease) (time.Duration, error) {
	if !wc.DeletionTimestamp.IsZero() {
		logf.FromContext(ctx).Info("WorkloadClass is being deleted, skipping PDB reconciliation")
		return 0, nil
	}
	owned, userPDBs, err := r.listNamespacePDBs(ctx, wc)
	if err != nil {
		r.reenqueueLeases(wc, pendingLeases...)
		return 0, err
	}
	if !protectsPods(condition.Reason, hasGuardrails) {
		logf.FromContext(ctx).Info("WorkloadClass is invalid, opening its PDBs")
		return 0, r.openOwnedPDBs(ctx, wc, owned, userPDBs)
	}
	enforcedWC, err := utils.NamespaceEnforcedWorkloadClass(ctx, r.Client, wc.Namespace)
	if err != nil {
		r.reenqueueLeases(wc, pendingLeases...)
		return 0, err
	}
	wcList := &workloadsv1.WorkloadClassList{}
	if err := r.List(ctx, wcList, client.InNamespace(wc.Namespace)); err != nil {
		r.reenqueueLeases(wc, pendingLeases...)
		return 0, fmt.Errorf("failed to list WorkloadClasses: %w", err)
	}
	summary, err := r.classifyClassPods(ctx, wc, enforcedWC, wcList.Items, userPDBs)
	if err != nil {
		r.reenqueueLeases(wc, pendingLeases...)
		return 0, err
	}
	return r.reconcilePDBsWithSnapshot(ctx, wc, condition, hasGuardrails, pendingLeases, owned, userPDBs, enforcedWC, wcList.Items, summary.governed)
}

func (r *WorkloadClassReconciler) reconcilePDBsWithSnapshot(
	ctx context.Context,
	wc *workloadsv1.WorkloadClass,
	condition metav1.Condition,
	hasGuardrails bool,
	pendingLeases []utils.PendingLease,
	owned, userPDBs []policyv1.PodDisruptionBudget,
	enforcedWC *workloadsv1.WorkloadClass,
	wcs []workloadsv1.WorkloadClass,
	governed []*corev1.Pod,
) (time.Duration, error) {
	log := logf.FromContext(ctx)

	if !wc.DeletionTimestamp.IsZero() {
		// Owned PDBs are garbage collected through their owner references.
		log.Info("WorkloadClass is being deleted, skipping PDB reconciliation")
		return 0, nil
	}

	if !protectsPods(condition.Reason, hasGuardrails) {
		log.Info("WorkloadClass is invalid, opening its PDBs")
		return 0, r.openOwnedPDBs(ctx, wc, owned, userPDBs)
	}

	leases := make(map[string]utils.PendingLease, len(pendingLeases))
	for _, lease := range pendingLeases {
		leases[lease.PodName] = lease
	}

	var errs []error
	var requeue time.Duration
	governedPDBs := make(map[string]bool, len(governed))
	ownedByName := make(map[string]*policyv1.PodDisruptionBudget, len(owned))
	for i := range owned {
		ownedByName[owned[i].Name] = &owned[i]
	}
	deleted := map[string]bool{}

	podsForPerPodPDB, groups := partitionPodsByGroup(wc, governed, governedPDBs)

	groupRequeue, groupErr := r.reconcileGroupModePDBs(ctx, wc, owned, ownedByName, groups, governedPDBs, deleted, leases)
	errs = append(errs, groupErr)
	requeue = minPositiveDuration(requeue, groupRequeue)

	for _, pod := range podsForPerPodPDB {
		if err := r.clearPodGroupLabel(ctx, pod); err != nil {
			errs = append(errs, err)
			continue
		}
		remaining, err := r.reconcilePodPDB(ctx, wc, pod, leases)
		if err != nil {
			if lease, ok := leases[pod.Name]; ok && lease.PodUID == pod.UID {
				r.reenqueueLeases(wc, lease)
			}
		}
		errs = append(errs, err)
		requeue = minPositiveDuration(requeue, remaining)
	}

	for i := range owned {
		pdb := &owned[i]
		if governedPDBs[pdb.Name] || deleted[pdb.Name] || utils.IsGroupPDB(pdb) {
			continue
		}

		pod, err := r.getPodForPDB(ctx, wc.Namespace, pdb)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		if utils.IsPodActive(pod) && !utils.IsPodCoveredByUserPDB(pod, userPDBs) {
			if bestMatch := utils.BestMatchWorkloadClassForPod(pod, enforcedWC, wcs); bestMatch != nil && bestMatch.Name != wc.Name && passedValidation(bestMatch, hasGuardrails) {
				// Another WorkloadClass governs the Pod now and will adopt its PDB.
				continue
			}
		}
		errs = append(errs, r.deletePDB(ctx, wc, pdb))
	}

	return requeue, errors.Join(errs...)
}

// classifyClassPods classifies active Pods whose best-match WorkloadClass is wc into governed Pods
// and Pods shadowed by user-created PDBs. An invalid PodSelector sets invalidSelector=true so validation
// status updates are not blocked and observability conditions report Status=Unknown instead of False.
func (r *WorkloadClassReconciler) classifyClassPods(ctx context.Context, wc, enforcedWC *workloadsv1.WorkloadClass, wcs []workloadsv1.WorkloadClass, userPDBs []policyv1.PodDisruptionBudget) (podGovernanceSummary, error) {
	if enforcedWC != nil && enforcedWC.Name != wc.Name {
		// The namespace's enforced WorkloadClass governs every Pod in the namespace.
		return podGovernanceSummary{}, nil
	}

	selector := labels.Everything()
	if enforcedWC == nil {
		if wc.Spec.PodSelector == nil {
			// A WorkloadClass without a PodSelector is never the best match for a Pod.
			return podGovernanceSummary{}, nil
		}
		s, err := metav1.LabelSelectorAsSelector(wc.Spec.PodSelector)
		if err != nil {
			return podGovernanceSummary{invalidSelector: true}, nil
		}
		selector = s
	}

	pods := &corev1.PodList{}
	if err := r.List(ctx, pods, client.InNamespace(wc.Namespace), client.MatchingLabelsSelector{Selector: selector}); err != nil {
		return podGovernanceSummary{}, fmt.Errorf("failed to list Pods: %w", err)
	}

	var summary podGovernanceSummary
	pdbSet := sets.New[string]()
	for i := range pods.Items {
		pod := &pods.Items[i]
		if !utils.IsPodActive(pod) {
			continue
		}
		if bestMatch := utils.BestMatchWorkloadClassForPod(pod, enforcedWC, wcs); bestMatch == nil || bestMatch.Name != wc.Name {
			continue
		}
		summary.matchedCount++
		if matching := utils.MatchingUserPDBNames(pod, userPDBs); len(matching) > 0 {
			summary.shadowedCount++
			pdbSet.Insert(matching...)
			continue
		}
		summary.governed = append(summary.governed, pod)
	}
	summary.shadowingPDBs = sets.List(pdbSet)
	return summary, nil
}

func matchedPodsCondition(generation int64, summary podGovernanceSummary) metav1.Condition {
	if summary.invalidSelector {
		return metav1.Condition{
			Type:               workloadsv1.ConditionTypeMatchedPods,
			Status:             metav1.ConditionUnknown,
			Reason:             workloadsv1.ReasonInvalidPodSelector,
			Message:            "Cannot evaluate matched Pods because podSelector is invalid",
			ObservedGeneration: generation,
			LastTransitionTime: metav1.Now(),
		}
	}
	if summary.matchedCount == 0 {
		return metav1.Condition{
			Type:               workloadsv1.ConditionTypeMatchedPods,
			Status:             metav1.ConditionFalse,
			Reason:             workloadsv1.ReasonZeroMatchedPods,
			Message:            "WorkloadClass matches no active Pods",
			ObservedGeneration: generation,
			LastTransitionTime: metav1.Now(),
		}
	}
	return metav1.Condition{
		Type:               workloadsv1.ConditionTypeMatchedPods,
		Status:             metav1.ConditionTrue,
		Reason:             workloadsv1.ReasonPodsMatched,
		Message:            "WorkloadClass matches at least one active Pod",
		ObservedGeneration: generation,
		LastTransitionTime: metav1.Now(),
	}
}

func shadowedByUserPDBCondition(generation int64, summary podGovernanceSummary) metav1.Condition {
	if summary.invalidSelector {
		return metav1.Condition{
			Type:               workloadsv1.ConditionTypeShadowedByUserPDB,
			Status:             metav1.ConditionUnknown,
			Reason:             workloadsv1.ReasonInvalidPodSelector,
			Message:            "Cannot evaluate user PDB shadowing because podSelector is invalid",
			ObservedGeneration: generation,
			LastTransitionTime: metav1.Now(),
		}
	}
	if summary.shadowedCount == 0 {
		return metav1.Condition{
			Type:               workloadsv1.ConditionTypeShadowedByUserPDB,
			Status:             metav1.ConditionFalse,
			Reason:             workloadsv1.ReasonNotShadowed,
			Message:            "No matched Pods are shadowed by user-created PodDisruptionBudgets",
			ObservedGeneration: generation,
			LastTransitionTime: metav1.Now(),
		}
	}
	return metav1.Condition{
		Type:               workloadsv1.ConditionTypeShadowedByUserPDB,
		Status:             metav1.ConditionTrue,
		Reason:             workloadsv1.ReasonShadowedByUserPDB,
		Message:            "One or more matched Pods are shadowed by user-created PodDisruptionBudgets",
		ObservedGeneration: generation,
		LastTransitionTime: metav1.Now(),
	}
}

func shadowedByUserPDBEventMessage(shadowedCount int, pdbNames []string) string {
	limit := min(len(pdbNames), maxReportedOverlaps)
	listed := utils.QuotedList(pdbNames[:limit])
	if extra := len(pdbNames) - limit; extra > 0 {
		listed = fmt.Sprintf("%s, and %d more", listed, extra)
	}
	return truncateMessage(fmt.Sprintf("%d matched Pod(s) are shadowed by user-created PodDisruptionBudget(s): %s", shadowedCount, listed), maxConditionMessageLen)
}

// reconcilePodPDB reconciles the PDB of a single governed Pod and returns the remaining time of its active lease,
// or 0 if it has none.
func (r *WorkloadClassReconciler) reconcilePodPDB(ctx context.Context, wc *workloadsv1.WorkloadClass, pod *corev1.Pod, leases map[string]utils.PendingLease) (time.Duration, error) {
	log := logf.FromContext(ctx).WithValues("pod", pod.Name)

	if err := r.ensurePodUIDLabel(ctx, pod); err != nil {
		return 0, err
	}

	existing := &policyv1.PodDisruptionBudget{}
	if err := r.Get(ctx, client.ObjectKey{Name: utils.PDBName(pod.Name), Namespace: pod.Namespace}, existing); err != nil {
		if !apierrors.IsNotFound(err) {
			return 0, fmt.Errorf("failed to get PDB for Pod %s: %w", pod.Name, err)
		}
		existing = nil
	}

	if lease, ok := leases[pod.Name]; ok && lease.PodUID == pod.UID {
		switch {
		case existing != nil && utils.SubjectAlreadyLeasing(existing, pod, lease.Subject):
			return utils.LeaseTimeRemaining(existing), nil
		case existing == nil || utils.AllowLease(existing, pod):
			if err := r.leasePodPDB(ctx, wc, pod, lease.Subject); err != nil {
				return 0, err
			}
			log.Info("Leased PDB", "subject", lease.Subject)
			return utils.LeaseDurationForPod(pod), nil
		default:
			log.Info("Discarding lease request, another subject holds an active lease", "subject", lease.Subject, "owner", existing.Annotations[utils.BypassOwner])
		}
	}

	if remaining := activeLeaseRemaining(existing, pod); remaining > 0 {
		// Leave the leased PDB open until the lease expires.
		return remaining, nil
	}

	return 0, r.syncPodPDB(ctx, wc, pod, true)
}

// activeLeaseRemaining returns the remaining time of an active lease on the PDB for this Pod instance, or 0.
func activeLeaseRemaining(pdb *policyv1.PodDisruptionBudget, pod *corev1.Pod) time.Duration {
	if pdb == nil || pdb.Labels[utils.PodUIDLabel] != string(pod.UID) || pdb.Annotations[utils.BypassOwner] == "" {
		return 0
	}
	return utils.LeaseTimeRemaining(pdb)
}

func (r *WorkloadClassReconciler) reenqueueLeases(wc *workloadsv1.WorkloadClass, leases ...utils.PendingLease) {
	for _, lease := range leases {
		pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: lease.PodName, Namespace: wc.Namespace, UID: lease.PodUID}}
		r.LeaseTracker.Enqueue(wc, pod, lease.Subject)
	}
}

// openOwnedPDBs opens the PDBs owned by an invalid WorkloadClass, and deletes those whose Pod no longer exists,
// is terminating or in a terminal phase, or is covered by a user-created PDB.
func (r *WorkloadClassReconciler) openOwnedPDBs(ctx context.Context, wc *workloadsv1.WorkloadClass, owned, userPDBs []policyv1.PodDisruptionBudget) error {
	var errs []error
	for i := range owned {
		pdb := &owned[i]
		if utils.IsGroupPDB(pdb) {
			errs = append(errs, r.openOrDeleteGroupPDB(ctx, wc, pdb, userPDBs))
			continue
		}
		pod, err := r.getPodForPDB(ctx, wc.Namespace, pdb)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		if !utils.IsPodActive(pod) || utils.IsPodCoveredByUserPDB(pod, userPDBs) {
			errs = append(errs, r.deletePDB(ctx, wc, pdb))
			continue
		}
		errs = append(errs, r.syncPodPDB(ctx, wc, pod, false))
	}
	return errors.Join(errs...)
}

func partitionPodsByGroup(wc *workloadsv1.WorkloadClass, governed []*corev1.Pod, governedPDBs map[string]bool) ([]*corev1.Pod, map[string][]*corev1.Pod) {
	groups := make(map[string][]*corev1.Pod)
	podsForPerPod := governed
	if utils.IsGroupDisruptionUnit(wc) {
		var ungrouped []*corev1.Pod
		for _, pod := range governed {
			if groupID, ok := utils.PodGroupID(pod, wc.Name, wc.Spec.DisruptionPolicy.GroupLabelKey); ok {
				groups[groupID] = append(groups[groupID], pod)
				governedPDBs[utils.GroupPDBName(wc.Name, groupID)] = true
			} else {
				ungrouped = append(ungrouped, pod)
			}
		}
		podsForPerPod = ungrouped
	}
	for _, pod := range podsForPerPod {
		governedPDBs[utils.PDBName(pod.Name)] = true
	}
	return podsForPerPod, groups
}

func (r *WorkloadClassReconciler) reconcileGroupModePDBs(
	ctx context.Context,
	wc *workloadsv1.WorkloadClass,
	owned []policyv1.PodDisruptionBudget,
	ownedByName map[string]*policyv1.PodDisruptionBudget,
	groups map[string][]*corev1.Pod,
	governedPDBs map[string]bool,
	deleted map[string]bool,
	leases map[string]utils.PendingLease,
) (time.Duration, error) {
	var errs []error
	// Delete stale Group PDBs BEFORE creating Per-Pod PDBs (Group -> Pod transition).
	for i := range owned {
		pdb := &owned[i]
		if utils.IsGroupPDB(pdb) && !governedPDBs[pdb.Name] {
			if err := r.deleteGroupPDBAndUnlabel(ctx, wc, pdb); err != nil {
				errs = append(errs, err)
			} else {
				deleted[pdb.Name] = true
			}
		}
	}
	if len(groups) == 0 {
		return 0, errors.Join(errs...)
	}
	var requeue time.Duration
	now := time.Now().UTC()
	for _, groupID := range slices.Sorted(maps.Keys(groups)) {
		gangPods := groups[groupID]
		// Delete owned Per-Pod PDBs BEFORE creating/labeling the Group PDB (Pod -> Group transition).
		readyPods, transitionErr := r.deletePerPodPDBsForGang(ctx, wc, gangPods, ownedByName, deleted)
		errs = append(errs, transitionErr)
		if len(readyPods) == 0 {
			continue
		}
		rem, err := r.reconcileGroupPDB(ctx, wc, groupID, readyPods, ownedByName[utils.GroupPDBName(wc.Name, groupID)], leases, now)
		if err != nil {
			errs = append(errs, err)
		}
		requeue = minPositiveDuration(requeue, rem)
	}
	return requeue, errors.Join(errs...)
}

// openOrDeleteGroupPDB opens an owned Group PDB for an invalid WorkloadClass if any active,
// non-user-PDB-shadowed Pod still carries its group label; otherwise deletes the orphaned Group PDB.
func (r *WorkloadClassReconciler) openOrDeleteGroupPDB(ctx context.Context, wc *workloadsv1.WorkloadClass, pdb *policyv1.PodDisruptionBudget, userPDBs []policyv1.PodDisruptionBudget) error {
	groupID := pdb.Labels[utils.PodGroupLabel]
	pods := &corev1.PodList{}
	if err := r.List(ctx, pods, client.InNamespace(wc.Namespace), client.MatchingLabels{utils.PodGroupLabel: groupID}); err != nil {
		return fmt.Errorf("failed to list Pods for Group PDB %s: %w", pdb.Name, err)
	}
	var errs []error
	hasActiveUncovered := false
	for i := range pods.Items {
		pod := &pods.Items[i]
		if !utils.IsPodActive(pod) {
			continue
		}
		if utils.IsPodCoveredByUserPDB(pod, userPDBs) {
			errs = append(errs, r.clearPodGroupLabel(ctx, pod))
			continue
		}
		hasActiveUncovered = true
	}
	if !hasActiveUncovered {
		errs = append(errs, r.deletePDB(ctx, wc, pdb))
		return errors.Join(errs...)
	}
	errs = append(errs, r.syncGroupPDB(ctx, wc, groupID, false, true))
	return errors.Join(errs...)
}

func (r *WorkloadClassReconciler) deleteGroupPDBAndUnlabel(ctx context.Context, wc *workloadsv1.WorkloadClass, pdb *policyv1.PodDisruptionBudget) error {
	groupID := pdb.Labels[utils.PodGroupLabel]
	if err := r.deletePDB(ctx, wc, pdb); err != nil {
		return err
	}
	if groupID == "" {
		return nil
	}
	pods := &corev1.PodList{}
	if err := r.List(ctx, pods, client.InNamespace(wc.Namespace), client.MatchingLabels{utils.PodGroupLabel: groupID}); err != nil {
		return fmt.Errorf("failed to list Pods for stale group %s: %w", groupID, err)
	}
	var errs []error
	for i := range pods.Items {
		errs = append(errs, r.clearPodGroupLabel(ctx, &pods.Items[i]))
	}
	return errors.Join(errs...)
}

func (r *WorkloadClassReconciler) deletePerPodPDBsForGang(
	ctx context.Context,
	wc *workloadsv1.WorkloadClass,
	gangPods []*corev1.Pod,
	ownedByName map[string]*policyv1.PodDisruptionBudget,
	deleted map[string]bool,
) ([]*corev1.Pod, error) {
	var errs []error
	ready := make([]*corev1.Pod, 0, len(gangPods))
	for _, pod := range gangPods {
		perPodName := utils.PDBName(pod.Name)
		if existing, ok := ownedByName[perPodName]; ok && !deleted[perPodName] {
			if err := r.deletePDB(ctx, wc, existing); err != nil {
				errs = append(errs, err)
				continue
			}
			deleted[perPodName] = true
		}
		ready = append(ready, pod)
	}
	return ready, errors.Join(errs...)
}

// reconcileGroupPDB labels every Pod in a gang with workloads.gke.io/pod-group, removes stale labels
// from Pods that left the gang (e.g., shadowed by a user PDB or moved to another WorkloadClass),
// applies any pending or active bypass lease, and reconciles the single Group PDB. Note: Group mode
// flips PDBs between 0 and "100%" atomically per gang (the open/closed protection decision).
func (r *WorkloadClassReconciler) reconcileGroupPDB(
	ctx context.Context,
	wc *workloadsv1.WorkloadClass,
	groupID string,
	gangPods []*corev1.Pod,
	existing *policyv1.PodDisruptionBudget,
	leases map[string]utils.PendingLease,
	now time.Time,
) (time.Duration, error) {
	var errs []error
	memberUIDs := make(map[string]bool, len(gangPods))
	for _, pod := range gangPods {
		memberUIDs[string(pod.UID)] = true
		if err := r.ensurePodGroupLabel(ctx, pod, groupID); err != nil {
			errs = append(errs, err)
		}
	}

	// Clear stale PodGroupLabel from any Pod still labeled with groupID that is no longer governed here.
	labeled := &corev1.PodList{}
	if err := r.List(ctx, labeled, client.InNamespace(wc.Namespace), client.MatchingLabels{utils.PodGroupLabel: groupID}); err != nil {
		errs = append(errs, fmt.Errorf("failed to list Pods for group %s: %w", groupID, err))
	} else {
		for i := range labeled.Items {
			p := &labeled.Items[i]
			if !memberUIDs[string(p.UID)] {
				errs = append(errs, r.clearPodGroupLabel(ctx, p))
			}
		}
	}

	// Respect an active bypass lease on the Group PDB until it expires.
	if existing != nil && existing.Labels[utils.PodGroupLabel] == groupID && existing.Annotations[utils.BypassOwner] != "" {
		if rem := utils.LeaseTimeRemaining(existing); rem > 0 {
			return rem, errors.Join(errs...)
		}
	}

	// Apply any pending lease requested by the disruption webhook for a Pod in this gang.
	for _, pod := range gangPods {
		if lease, ok := leases[pod.Name]; ok && lease.PodUID == pod.UID {
			leaseDur := utils.LeaseDurationForPod(pod)
			if err := r.leaseGroupPDB(ctx, wc, groupID, lease.Subject, leaseDur); err != nil {
				r.reenqueueLeases(wc, lease)
				errs = append(errs, err)
				return 0, errors.Join(errs...)
			}
			return leaseDur, errors.Join(errs...)
		}
	}

	gangReady, gangRequeue := gangReadyForDisruption(wc, gangPods, now)
	if err := r.syncGroupPDB(ctx, wc, groupID, true, gangReady); err != nil {
		errs = append(errs, err)
	}
	return gangRequeue, errors.Join(errs...)
}

// gangReadyForDisruption evaluates whether an entire gang meets the WorkloadClass's
// MinInitialRunDurationDays requirement and returns how long until the youngest active
// Pod in the gang becomes eligible (0 if already ready or not gated by pod age).
func gangReadyForDisruption(wc *workloadsv1.WorkloadClass, gangPods []*corev1.Pod, now time.Time) (bool, time.Duration) {
	if wc.Spec.DisruptionPolicy.EmergencyOverride || wc.Status.MaintenanceReadiness == workloadsv1.ReadinessOverdue {
		return true, 0
	}
	if wc.Status.MaintenanceReadiness != workloadsv1.ReadinessReady {
		return false, 0
	}
	if wc.Spec.DisruptionPolicy.MinInitialRunDurationDays > 0 {
		minRunDuration := time.Duration(wc.Spec.DisruptionPolicy.MinInitialRunDurationDays) * 24 * time.Hour
		var maxRemaining time.Duration
		for _, pod := range gangPods {
			if !utils.IsPodActive(pod) {
				continue
			}
			if rem := minRunDuration - now.Sub(pod.CreationTimestamp.Time); rem > 0 {
				maxRemaining = max(maxRemaining, rem)
			}
		}
		if maxRemaining > 0 {
			return false, maxRemaining
		}
	}
	return true, 0
}

// clearPodGroupLabel removes workloads.gke.io/pod-group from pod when it is no longer governed in Group mode.
func (r *WorkloadClassReconciler) clearPodGroupLabel(ctx context.Context, pod *corev1.Pod) error {
	if pod == nil || pod.Labels[utils.PodGroupLabel] == "" {
		return nil
	}
	patch := client.MergeFrom(pod.DeepCopy())
	delete(pod.Labels, utils.PodGroupLabel)
	if err := r.Patch(ctx, pod, patch); err != nil {
		return fmt.Errorf("failed to remove gang group label from Pod %s: %w", pod.Name, err)
	}
	return nil
}

// ensurePodGroupLabel labels the Pod with workloads.gke.io/pod-group so its Group PDB can select it.
func (r *WorkloadClassReconciler) ensurePodGroupLabel(ctx context.Context, pod *corev1.Pod, groupID string) error {
	if pod.Labels[utils.PodGroupLabel] == groupID {
		return nil
	}
	patch := client.MergeFrom(pod.DeepCopy())
	if pod.Labels == nil {
		pod.Labels = map[string]string{}
	}
	pod.Labels[utils.PodGroupLabel] = groupID
	if err := r.Patch(ctx, pod, patch); err != nil {
		return fmt.Errorf("failed to label Pod %s with gang group: %w", pod.Name, err)
	}
	return nil
}

// leaseGroupPDB opens the gang's Group PDB with a temporary bypass lease for subject.
func (r *WorkloadClassReconciler) leaseGroupPDB(ctx context.Context, wc *workloadsv1.WorkloadClass, groupID string, subject workloadsv1.Subject, leaseDuration time.Duration) error {
	pdb := utils.GroupPDBBase(wc, groupID)
	if _, err := controllerutil.CreateOrUpdate(ctx, r.Client, pdb, func() error {
		if err := r.claimPDB(wc, pdb); err != nil {
			return err
		}
		return utils.GroupPDBWithLease(wc, groupID, pdb, subject, leaseDuration)
	}); err != nil {
		return fmt.Errorf("failed to lease Group PDB %s: %w", pdb.Name, err)
	}
	return nil
}

// syncGroupPDB creates or updates the gang's Group PDB to match the WorkloadClass policy.
func (r *WorkloadClassReconciler) syncGroupPDB(ctx context.Context, wc *workloadsv1.WorkloadClass, groupID string, isValid, gangReady bool) error {
	pdb := utils.GroupPDBBase(wc, groupID)
	op, err := controllerutil.CreateOrUpdate(ctx, r.Client, pdb, func() error {
		if err := r.claimPDB(wc, pdb); err != nil {
			return err
		}
		return utils.SyncGroupPDBWithWorkloadClass(wc, groupID, pdb, isValid, gangReady)
	})
	if err != nil {
		return fmt.Errorf("failed to reconcile Group PDB %s: %w", pdb.Name, err)
	}
	logf.FromContext(ctx).V(1).Info("Reconciled Group PDB", "pdb", pdb.Name, "group", groupID, "operation", op)
	return nil
}

// ensurePodUIDLabel labels the Pod with workloads.gke.io/pod-uid so that its Per-Pod PDB can select it.
func (r *WorkloadClassReconciler) ensurePodUIDLabel(ctx context.Context, pod *corev1.Pod) error {
	if pod.Labels[utils.PodUIDLabel] == string(pod.UID) {
		return nil
	}
	patch := client.MergeFrom(pod.DeepCopy())
	if pod.Labels == nil {
		pod.Labels = map[string]string{}
	}
	pod.Labels[utils.PodUIDLabel] = string(pod.UID)
	if err := r.Patch(ctx, pod, patch); err != nil {
		return fmt.Errorf("failed to label Pod %s: %w", pod.Name, err)
	}
	return nil
}

// syncPodPDB creates or updates the Pod's PDB to match the WorkloadClass' disruption policy.
func (r *WorkloadClassReconciler) syncPodPDB(ctx context.Context, wc *workloadsv1.WorkloadClass, pod *corev1.Pod, isValid bool) error {
	var (
		pdb *policyv1.PodDisruptionBudget
		op  controllerutil.OperationResult
	)
	if err := utils.RetryOnConflictWithReader(r.Client, r.APIReader, func(rc client.Client) error {
		pdb = utils.PDBBase(pod)
		var err error
		op, err = controllerutil.CreateOrUpdate(ctx, rc, pdb, func() error {
			if err := r.claimPDB(wc, pdb); err != nil {
				return err
			}
			return utils.SyncPDBWithWorkloadClass(wc, pod, pdb, isValid)
		})
		return err
	}); err != nil {
		return fmt.Errorf("failed to reconcile PDB %s: %w", utils.PDBName(pod.Name), err)
	}
	logf.FromContext(ctx).V(1).Info("Reconciled PDB", "pdb", pdb.Name, "operation", op)
	return nil
}

// leasePodPDB creates or updates the Pod's PDB with a lease for the subject.
func (r *WorkloadClassReconciler) leasePodPDB(ctx context.Context, wc *workloadsv1.WorkloadClass, pod *corev1.Pod, subject workloadsv1.Subject) error {
	if err := utils.RetryOnConflictWithReader(r.Client, r.APIReader, func(rc client.Client) error {
		pdb := utils.PDBBase(pod)
		_, err := controllerutil.CreateOrUpdate(ctx, rc, pdb, func() error {
			if err := r.claimPDB(wc, pdb); err != nil {
				return err
			}
			return utils.PDBWithLease(pdb, pod, subject)
		})
		return err
	}); err != nil {
		return fmt.Errorf("failed to lease PDB %s: %w", utils.PDBName(pod.Name), err)
	}
	return nil
}

// claimPDB sets the WorkloadClass as the controller of the PDB, taking over ownership from another WorkloadClass
// if needed (e.g., when the Pod's best-match WorkloadClass changes). It refuses to modify a PDB that exists but is
// not managed by a WorkloadClass.
func (r *WorkloadClassReconciler) claimPDB(wc *workloadsv1.WorkloadClass, pdb *policyv1.PodDisruptionBudget) error {
	if pdb.ResourceVersion != "" && !utils.IsWorkloadClassManagedPDB(pdb) {
		return fmt.Errorf("PDB %s/%s already exists and is not managed by a WorkloadClass", pdb.Namespace, pdb.Name)
	}
	if owner := metav1.GetControllerOf(pdb); owner != nil && owner.UID != wc.UID {
		refs := make([]metav1.OwnerReference, 0, len(pdb.OwnerReferences))
		for _, ref := range pdb.OwnerReferences {
			if ref.Controller == nil || !*ref.Controller {
				refs = append(refs, ref)
			}
		}
		pdb.OwnerReferences = refs
	}
	return controllerutil.SetControllerReference(wc, pdb, r.Scheme)
}

// deletePDB deletes a PDB if it is still controlled by the WorkloadClass. The resourceVersion precondition
// prevents deleting a PDB that another WorkloadClass adopted after it was read.
func (r *WorkloadClassReconciler) deletePDB(ctx context.Context, wc *workloadsv1.WorkloadClass, pdb *policyv1.PodDisruptionBudget) error {
	current := &policyv1.PodDisruptionBudget{}
	if err := r.Get(ctx, client.ObjectKeyFromObject(pdb), current); err != nil {
		return client.IgnoreNotFound(err)
	}
	if !metav1.IsControlledBy(current, wc) {
		return nil
	}
	if err := r.Delete(ctx, current, client.Preconditions{UID: &current.UID, ResourceVersion: &current.ResourceVersion}); err != nil {
		if apierrors.IsNotFound(err) {
			return nil
		}
		return fmt.Errorf("failed to delete PDB %s: %w", pdb.Name, err)
	}
	logf.FromContext(ctx).Info("Deleted PDB", "pdb", pdb.Name)
	return nil
}

// getPod returns the Pod, or nil if it does not exist.
func (r *WorkloadClassReconciler) getPod(ctx context.Context, namespace, name string) (*corev1.Pod, error) {
	pod := &corev1.Pod{}
	if err := r.Get(ctx, client.ObjectKey{Name: name, Namespace: namespace}, pod); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("failed to get Pod %s: %w", name, err)
	}
	return pod, nil
}

// getPodForPDB returns the Pod targeted by a WorkloadClass-managed Per-Pod PDB, or nil if it does not exist.
// For PDB names that were truncated to MaxPDBNameLength, it falls back to matching Pods in the namespace by
// utils.PDBName(pod.Name) if the direct lookup by stripped prefix finds no Pod.
func (r *WorkloadClassReconciler) getPodForPDB(ctx context.Context, namespace string, pdb *policyv1.PodDisruptionBudget) (*corev1.Pod, error) {
	if utils.IsGroupPDB(pdb) {
		return nil, fmt.Errorf("PDB %s/%s is a Group PDB, not a Per-Pod PDB", namespace, pdb.Name)
	}
	podName := utils.PodNameFromPDBName(pdb.Name)
	if podName == "" {
		return nil, fmt.Errorf("PDB %s/%s does not match the Per-Pod PDB naming prefix", namespace, pdb.Name)
	}
	pod, err := r.getPod(ctx, namespace, podName)
	if err != nil || pod != nil || len(pdb.Name) < utils.MaxPDBNameLength {
		return pod, err
	}
	pods := &corev1.PodList{}
	if err := r.List(ctx, pods, client.InNamespace(namespace)); err != nil {
		return nil, fmt.Errorf("failed to list Pods in namespace %s: %w", namespace, err)
	}
	for i := range pods.Items {
		if utils.PDBName(pods.Items[i].Name) == pdb.Name {
			return &pods.Items[i], nil
		}
	}
	return nil, nil
}

// passedValidation returns true if the WorkloadClass' status shows that it protects the Pods it governs (see
// protectsPods).
func passedValidation(wc *workloadsv1.WorkloadClass, hasGuardrails bool) bool {
	cond := utils.DisruptionValidatedCondition(wc)
	return cond != nil && protectsPods(cond.Reason, hasGuardrails)
}

// protectsPods reports whether a WorkloadClass whose Validated condition has the given reason creates and keeps
// Per-Pod PDBs for the Pods it governs.
//
// Only WorkloadClasses validated against at least one guardrail protect Pods. A WorkloadClass whose only
// validation issue is a PodSelector overlap with another WorkloadClass (SelectorOverlap) still complies with the
// guardrails and keeps protecting its Pods: each Pod is governed by a single best-match WorkloadClass, so the
// overlap is resolved per Pod rather than by dropping protection for every overlapping WorkloadClass.
func protectsPods(reason string, hasGuardrails bool) bool {
	return reason == workloadsv1.ReasonValidationPassed || (reason == workloadsv1.ReasonSelectorOverlap && hasGuardrails)
}

func (r *WorkloadClassReconciler) calculateReadiness(ctx context.Context, wc *workloadsv1.WorkloadClass) (workloadsv1.MaintenanceReadiness, time.Duration, error) {
	return r.calculateReadinessWithPods(ctx, wc, nil, false)
}

func (r *WorkloadClassReconciler) calculateReadinessWithPods(ctx context.Context, wc *workloadsv1.WorkloadClass, matchedPods []corev1.Pod, hasMatchedPods bool) (workloadsv1.MaintenanceReadiness, time.Duration, error) {
	log := logf.FromContext(ctx)
	now := time.Now().UTC()

	// 1. Emergency Override
	if wc.Spec.DisruptionPolicy.EmergencyOverride {
		return workloadsv1.ReadinessReady, 0, nil
	}

	// 2. Check Overdue (Maximum Protected Duration)
	isOverdue, untilOverdue := timeUntilOverdue(wc, now)
	if isOverdue {
		log.Info(fmt.Sprintf("Time since last disruption for WorkloadClass %s/%s exceeds MaxNonDisruptionDurationDays. WorkloadClass is overdue for maintenance", wc.Namespace, wc.Name))
		return workloadsv1.ReadinessOverdue, 0, nil
	}

	// 3. Check Temporal Windows
	inWindow, nextWindow := utils.IsTimeInWindows(ctx, now, wc.Spec.DisruptionPolicy.AllowedDisruptionWindows)
	if !inWindow {
		return workloadsv1.ReadinessNotReady, minPositiveDuration(nextWindow, untilOverdue), nil
	}

	// Get pods for the next two checks when not already loaded during LastDisruptionTime derivation.
	if !hasMatchedPods {
		var err error
		matchedPods, err = r.matchedWorkloadPods(ctx, wc)
		if err != nil {
			return workloadsv1.ReadinessNotReady, 0, err
		}
	}

	// 4. Check Pod Ages (Min Initial Run). In Group mode, pod-age gating is evaluated per gang inside
	// reconcileGroupPDB so a young worker in one gang does not block disruption of older independent gangs.
	if wc.Spec.DisruptionPolicy.MinInitialRunDurationDays > 0 && !utils.IsGroupDisruptionUnit(wc) {
		minRunDuration := time.Duration(wc.Spec.DisruptionPolicy.MinInitialRunDurationDays) * 24 * time.Hour
		for _, pod := range matchedPods {
			if !utils.IsPodActive(&pod) {
				continue
			}
			if now.Sub(pod.CreationTimestamp.Time) < minRunDuration {
				// Pod hasn't run long enough
				return workloadsv1.ReadinessNotReady, minPositiveDuration(minRunDuration-now.Sub(pod.CreationTimestamp.Time), untilOverdue), nil
			}
		}
	}

	// 5. Check if grace period has passed for all pods (GraceTerminationDurationSeconds)
	if wc.Spec.DisruptionPolicy.GraceTerminationDurationSeconds > 0 {
		gracePeriodsPassed := true
		maxTimeForGracePeriod := 0 * time.Second
		for _, pod := range matchedPods {
			// Check the grace period has passed for this pod. We want all grace periods to have passed.
			gracePeriodsPassed, maxTimeForGracePeriod = evaluatePodGracePeriod(wc, &pod, now, gracePeriodsPassed, maxTimeForGracePeriod)
		}

		if !gracePeriodsPassed {
			// Grace periods have not passed
			return workloadsv1.ReadinessNotReady, minPositiveDuration(maxTimeForGracePeriod, untilOverdue), nil
		}
	}

	return workloadsv1.ReadinessReady, minPositiveDuration(nextWindow, untilOverdue), nil
}

// matchedWorkloadPods returns all non-terminal Pods in wc's namespace whose best-match
// WorkloadClass is wc.
func (r *WorkloadClassReconciler) matchedWorkloadPods(ctx context.Context, wc *workloadsv1.WorkloadClass) ([]corev1.Pod, error) {
	enforcedWC, err := utils.NamespaceEnforcedWorkloadClass(ctx, r.Client, wc.Namespace)
	if err != nil {
		return nil, err
	}
	if enforcedWC != nil && enforcedWC.Name != wc.Name {
		return nil, nil
	}

	selector := labels.Everything()
	if enforcedWC == nil {
		if wc.Spec.PodSelector == nil {
			return nil, nil
		}
		s, err := metav1.LabelSelectorAsSelector(wc.Spec.PodSelector)
		if err != nil {
			return nil, fmt.Errorf("invalid podSelector: %w", err)
		}
		selector = s
	}

	pods := &corev1.PodList{}
	if err := r.List(ctx, pods, client.InNamespace(wc.Namespace), client.MatchingLabelsSelector{Selector: selector}); err != nil {
		return nil, err
	}
	wcs := &workloadsv1.WorkloadClassList{}
	if err := r.List(ctx, wcs, client.InNamespace(wc.Namespace)); err != nil {
		return nil, err
	}

	var matched []corev1.Pod
	for i := range pods.Items {
		pod := &pods.Items[i]
		if pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed {
			continue
		}
		if bestMatch := utils.BestMatchWorkloadClassForPod(pod, enforcedWC, wcs.Items); bestMatch == nil || bestMatch.Name != wc.Name {
			continue
		}
		matched = append(matched, *pod)
	}
	return matched, nil
}

// deriveLastDisruptionTime derives a monotonic update for wc.Status.LastDisruptionTime from the
// oldest active governed Pod's CreationTimestamp.
//
// It returns (next, true) only when at least one active Pod has a non-zero CreationTimestamp and
// the oldest such timestamp (truncated to whole seconds to match RFC3339 status serialization) is
// strictly after the current baseline (wc.Status.LastDisruptionTime if set, otherwise
// wc.CreationTimestamp). It never moves LastDisruptionTime backwards when adopting older Pods.
func deriveLastDisruptionTime(wc *workloadsv1.WorkloadClass, pods []corev1.Pod) (*metav1.Time, bool) {
	if wc == nil {
		return nil, false
	}
	var oldest metav1.Time
	for i := range pods {
		pod := &pods[i]
		if !utils.IsPodActive(pod) || pod.CreationTimestamp.IsZero() {
			continue
		}
		if oldest.IsZero() || pod.CreationTimestamp.Before(&oldest) {
			oldest = pod.CreationTimestamp
		}
	}
	if oldest.IsZero() {
		return nil, false
	}

	baseline := wc.CreationTimestamp
	if wc.Status.LastDisruptionTime != nil {
		baseline = *wc.Status.LastDisruptionTime
	}
	truncated := metav1.NewTime(oldest.Truncate(time.Second))
	if !baseline.IsZero() && !truncated.After(baseline.Truncate(time.Second)) {
		return nil, false
	}
	return &truncated, true
}

// nextLastDisruptionTime advances wc.Status.LastDisruptionTime in memory when the oldest active
// governed Pod's CreationTimestamp is strictly after the current baseline, returning the new
// timestamp (if advanced) along with the fetched matched Pods and whether they were loaded so
// calculateReadinessWithPods can reuse them without re-listing.
func (r *WorkloadClassReconciler) nextLastDisruptionTime(ctx context.Context, wc *workloadsv1.WorkloadClass, disruptionCond *metav1.Condition) (*metav1.Time, []corev1.Pod, bool, error) {
	if !utils.IsValidated(disruptionCond) {
		return nil, nil, false, nil
	}
	matchedPods, err := r.matchedWorkloadPods(ctx, wc)
	if err != nil {
		return nil, nil, false, err
	}
	next, ok := deriveLastDisruptionTime(wc, matchedPods)
	if !ok {
		return nil, matchedPods, true, nil
	}
	wc.Status.LastDisruptionTime = next
	return next, matchedPods, true, nil
}

// applyMonotonicLastDisruptionTime sets wc.Status.LastDisruptionTime to next only if next is
// non-nil and strictly after any existing timestamp (truncated to whole seconds).
func applyMonotonicLastDisruptionTime(wc *workloadsv1.WorkloadClass, next *metav1.Time) bool {
	if next == nil {
		return false
	}
	if wc.Status.LastDisruptionTime != nil && !next.After(wc.Status.LastDisruptionTime.Truncate(time.Second)) {
		return false
	}
	t := *next
	wc.Status.LastDisruptionTime = &t
	return true
}

// placementPluginCondition returns a PlacementPluginAttached metav1.Condition from the WorkloadClass status if it matches
// the current Generation. If no such Condition exists, a new one is created. If the WorkloadClass does not have an
// InfrastructureProfileRef, no Condition is returned.
func placementPluginCondition(ctx context.Context, wc *workloadsv1.WorkloadClass) *metav1.Condition {
	log := logf.FromContext(ctx)
	if wc.Spec.InfrastructureProfileRef == nil {
		log.Info(fmt.Sprintf("WorkloadClass %s/%s does not have an InfrastructureProfileRef set", wc.Namespace, wc.Name))
		return nil
	}

	if existing := meta.FindStatusCondition(wc.Status.Conditions, workloadsv1.ConditionTypePlacementPluginAttached); existing != nil && existing.ObservedGeneration == wc.Generation {
		log.Info(fmt.Sprintf("WorkloadClass %s/%s has a Placement Plugin condition. Status: %s, reason: %s, message: %s", wc.Namespace, wc.Name, existing.Status, existing.Reason, existing.Message))
		cond := *existing
		return &cond
	}

	// The placement plugin has not attached for the current generation
	return &metav1.Condition{
		Type:               workloadsv1.ConditionTypePlacementPluginAttached,
		Status:             metav1.ConditionFalse,
		Reason:             workloadsv1.ReasonPluginPending,
		Message:            fmt.Sprintf("Waiting for plugin controller to reconcile %s", wc.Spec.InfrastructureProfileRef.Kind),
		ObservedGeneration: wc.Generation,
		LastTransitionTime: metav1.Now(),
	}
}

const (
	placementUnattachedMsg = "WorkloadClass references an infrastructure profile, but the plugin has not attached"
	validationPassedMsg    = "WorkloadClass adheres to all Guardrail constraints"
	noGuardrailsMsg        = "No Guardrails found to validate against"
	vpaNotInstalledMsg     = "VPA is not installed; rightsizing is not applied"
	disjointDaysOfWeekMsg  = "cluster guardrails restrict `daysOfWeek` to disjoint sets, so no disruption window can comply; contact your cluster administrator"
	maxConditionMessageLen = 32768
	maxReportedOverlaps    = 5
)

func reconcileConditions(validation, placement *metav1.Condition) {
	if validation == nil || placement == nil || placement.Status == metav1.ConditionTrue {
		return
	}

	addPlacementViolation(validation, placement)
}

func addPlacementViolation(validation, placement *metav1.Condition) {
	violationMsg := placementUnattachedMsg
	if placement.Message != "" {
		violationMsg = fmt.Sprintf("%s: %s", placementUnattachedMsg, placement.Message)
	}

	if validation.Status == metav1.ConditionFalse {
		validation.Message = truncateMessage(validation.Message+"; "+violationMsg, maxConditionMessageLen)
	} else {
		validation.Message = truncateMessage(violationMsg, maxConditionMessageLen)
	}

	validation.Status = metav1.ConditionFalse
	validation.Reason = workloadsv1.ReasonValidationFailed
	validation.LastTransitionTime = metav1.Now()
}

// timeUntilOverdue evaluates whether the WorkloadClass has exceeded its configured
// maxNonDisruptionDurationDays without disruption and, if not, returns how long
// remains until it becomes overdue. An unset (0) or negative value places no upper
// bound and returns (false, 0).
func timeUntilOverdue(wc *workloadsv1.WorkloadClass, now time.Time) (bool, time.Duration) {
	if wc == nil || wc.Spec.DisruptionPolicy.MaxNonDisruptionDurationDays <= 0 {
		return false, 0
	}
	maxDuration := time.Duration(wc.Spec.DisruptionPolicy.MaxNonDisruptionDurationDays) * 24 * time.Hour
	anchor := wc.CreationTimestamp.Time
	if wc.Status.LastDisruptionTime != nil {
		anchor = wc.Status.LastDisruptionTime.Time
	}
	elapsed := now.Sub(anchor)
	if elapsed >= maxDuration {
		return true, 0
	}
	return false, maxDuration - elapsed
}

func overdue(wc *workloadsv1.WorkloadClass, now time.Time) bool {
	if wc == nil {
		return false
	}
	isOverdue, _ := timeUntilOverdue(wc, now)
	return isOverdue
}

func evaluatePodGracePeriod(wc *workloadsv1.WorkloadClass, pod *corev1.Pod, now time.Time, gracePeriodsPassed bool, maxDuration time.Duration) (bool, time.Duration) {
	gracePeriodPassedForPod, timeUntilGracePeriodPassed := gracePeriodPassed(wc, pod, now)

	gracePeriodsPassed = gracePeriodsPassed && gracePeriodPassedForPod
	maxDurationForGracePeriod := max(maxDuration, timeUntilGracePeriodPassed)

	return gracePeriodsPassed, maxDurationForGracePeriod
}

// gracePeriodPassed returns true if the GraceTerminationDurationSeconds has passed for the Pod, indicating that maintenance should not be blocked.
//
// It checks if the pod has a DeletionTimestamp, which indicates when the pod began deletion.
// The function then compares the WorkloadClass' GraceTerminationDurationSeconds against the time passed since the DeletionTimestamp.
//
// If the time passed is not greater than or equal to the GraceTerminationDurationSeconds, the function returns false and the time remaining until the grace period expires.
// If the time passed is greater than or equal to the GraceTerminationDurationSeconds, the function returns, and the WorkloadClass is marked Ready for maintenance.
func gracePeriodPassed(wc *workloadsv1.WorkloadClass, pod *corev1.Pod, now time.Time) (bool, time.Duration) {
	gracePeriod := wc.Spec.DisruptionPolicy.GraceTerminationDurationSeconds

	// Check if Pod's deletion timestamp is set
	if pod.DeletionTimestamp == nil {
		return true, time.Duration(0) * time.Second
	}

	// Check if the grace period has passed
	// GraceTerminationDurationSeconds - time passed since deletion timestamp
	diff := (time.Duration(gracePeriod) * time.Second) - now.Sub(pod.DeletionTimestamp.Time)
	return diff <= 0, diff
}

// validatedCondition builds the Validated condition for the WorkloadClass.
//
// Spec, guardrail, capacity strategy, and resource management violations take precedence and are reported with
// ReasonValidationFailed.
// If the only problem is that the PodSelector overlaps with other WorkloadClasses in the namespace,
// ReasonSelectorOverlap is used instead. Overlap is intentionally reported symmetrically on every
// WorkloadClass involved so that any affected workload owner sees the conflict, while keeping a
// distinct Reason from ReasonValidationFailed so that consumers can tell guardrail compliance apart from
// selector ambiguity.
func validatedCondition(
	ctx context.Context,
	wc *workloadsv1.WorkloadClass,
	guardrails *workloadsv1.WorkloadClassGuardrailList,
	overlapping []workloadsv1.WorkloadClass,
) metav1.Condition {
	violations := validateSpec(wc)
	violations = append(violations, validateAgainstGuardrails(wc, guardrails.Items)...)
	violations = append(violations, validateCapacityStrategy(ctx, wc, guardrails)...)
	violations = append(violations, validateResourceManagement(wc, guardrails.Items)...)
	return buildValidationCondition(workloadsv1.ConditionTypeValidated, wc.Generation, violations, overlapping, len(guardrails.Items) > 0)
}

func disruptionValidatedCondition(
	wc *workloadsv1.WorkloadClass,
	guardrails *workloadsv1.WorkloadClassGuardrailList,
	overlapping []workloadsv1.WorkloadClass,
) metav1.Condition {
	violations := validateSpec(wc)
	violations = append(violations, validateAgainstGuardrails(wc, guardrails.Items)...)
	return buildValidationCondition(workloadsv1.ConditionTypeDisruptionValidated, wc.Generation, violations, overlapping, len(guardrails.Items) > 0)
}

func placementValidatedCondition(
	ctx context.Context,
	wc *workloadsv1.WorkloadClass,
	guardrails *workloadsv1.WorkloadClassGuardrailList,
	pluginCond *metav1.Condition,
	overlapping []workloadsv1.WorkloadClass,
) *metav1.Condition {
	if wc.Spec.CapacityStrategy == nil && wc.Spec.InfrastructureProfileRef == nil {
		return nil
	}
	var violations []string
	if wc.Spec.PodSelector != nil {
		if _, err := metav1.LabelSelectorAsSelector(wc.Spec.PodSelector); err != nil {
			violations = append(violations, fmt.Sprintf("`podSelector` must be a valid label selector: %v", err))
		}
	}
	violations = append(violations, validateCapacityStrategy(ctx, wc, guardrails)...)
	cond := buildValidationCondition(workloadsv1.ConditionTypePlacementValidated, wc.Generation, violations, overlapping, len(guardrails.Items) > 0)
	reconcileConditions(&cond, pluginCond)
	return &cond
}

// resourceManagementValidatedCondition builds the ResourceManagementValidated condition, which gates the
// HorizontalPodAutoscalers and VerticalPodAutoscalers created for the workloads that the WorkloadClass governs.
// It returns nil when the WorkloadClass has no resourceManagement, so the reconciler removes any stale condition.
//
// Like the other per-pillar conditions, it reports a PodSelector overlap with ReasonSelectorOverlap only when
// there is no other violation, so consumers can keep treating an overlapping WorkloadClass as valid.
//
// When the VerticalPodAutoscaler is not installed and the WorkloadClass enables rightsizing, the message says that
// rightsizing is not applied. The status doesn't change: autoscaling only needs the core HorizontalPodAutoscaler
// API, so it keeps working.
func resourceManagementValidatedCondition(
	wc *workloadsv1.WorkloadClass,
	guardrails *workloadsv1.WorkloadClassGuardrailList,
	overlapping []workloadsv1.WorkloadClass,
	vpaInstalled bool,
) *metav1.Condition {
	if wc.Spec.ResourceManagement == nil {
		return nil
	}
	var violations []string
	if wc.Spec.PodSelector != nil {
		if _, err := metav1.LabelSelectorAsSelector(wc.Spec.PodSelector); err != nil {
			violations = append(violations, fmt.Sprintf("`podSelector` must be a valid label selector: %v", err))
		}
	}
	violations = append(violations, validateResourceManagement(wc, guardrails.Items)...)
	cond := buildValidationCondition(workloadsv1.ConditionTypeResourceManagementValidated, wc.Generation, violations, overlapping, len(guardrails.Items) > 0)
	if !vpaInstalled && rightsizingEnabled(wc) {
		cond.Message = truncateMessage(cond.Message+"; "+vpaNotInstalledMsg, maxConditionMessageLen)
	}
	return &cond
}

// rightsizingEnabled reports whether the WorkloadClass sets rightsizing with a mode other than Off.
func rightsizingEnabled(wc *workloadsv1.WorkloadClass) bool {
	rm := wc.Spec.ResourceManagement
	return rm != nil && rm.Rightsizing != nil && utils.RightsizingModeOrDefault(rm.Rightsizing.Mode) != workloadsv1.RightsizingModeOff
}

// recordVPANotInstalled records a VPANotInstalled warning event when the WorkloadClass enables rightsizing but the
// VerticalPodAutoscaler is not installed. It is recorded only when the ResourceManagementValidated condition, whose
// message reports the same problem, changed, so that the reconciles triggered by Pod and PDB events don't repeat it.
func (r *WorkloadClassReconciler) recordVPANotInstalled(wc *workloadsv1.WorkloadClass, conditionChanged bool) {
	if !conditionChanged || r.VPAInstalled || r.Recorder == nil || !rightsizingEnabled(wc) {
		return
	}
	r.Recorder.Eventf(wc, nil, corev1.EventTypeWarning, EventReasonVPANotInstalled, "ValidateResourceManagement", vpaNotInstalledMsg)
}

// validateResourceManagement returns the problems in the WorkloadClass resourceManagement that the CRD schema
// does not catch, and the effective guardrail resourceManagement constraints that it violates. Guardrail names
// are omitted, as in validateAgainstGuardrails, and constraints across all guardrails are combined into the
// strictest effective limit.
func validateResourceManagement(wc *workloadsv1.WorkloadClass, guardrails []workloadsv1.WorkloadClassGuardrail) []string {
	if wc.Spec.ResourceManagement == nil {
		return nil
	}
	violations := utils.ResourceManagementSpecViolations(wc.Spec.ResourceManagement)
	return append(violations, utils.ResourceManagementViolations(wc, utils.EffectiveResourceManagementConstraints(guardrails))...)
}

// setOrRemoveStatusCondition sets cond in conditions, or removes the condition of type condType when cond is nil. It
// reports whether conditions changed.
func setOrRemoveStatusCondition(conditions *[]metav1.Condition, condType string, cond *metav1.Condition) bool {
	if cond == nil {
		return meta.RemoveStatusCondition(conditions, condType)
	}
	return meta.SetStatusCondition(conditions, *cond)
}

func buildValidationCondition(
	condType string,
	generation int64,
	violations []string,
	overlapping []workloadsv1.WorkloadClass,
	hasGuardrails bool,
) metav1.Condition {
	cond := metav1.Condition{
		Type:               condType,
		Status:             metav1.ConditionTrue,
		Reason:             workloadsv1.ReasonValidationPassed,
		Message:            validationPassedMsg,
		LastTransitionTime: metav1.Now(),
		ObservedGeneration: generation,
	}

	overlapMsg := selectorOverlapMessage(overlapping)
	switch {
	case len(violations) > 0:
		if overlapMsg != "" {
			violations = append(violations, overlapMsg)
		}
		cond.Status = metav1.ConditionFalse
		cond.Reason = workloadsv1.ReasonValidationFailed
		cond.Message = truncateMessage(strings.Join(violations, "; "), maxConditionMessageLen)
	case overlapMsg != "":
		cond.Status = metav1.ConditionFalse
		cond.Reason = workloadsv1.ReasonSelectorOverlap
		cond.Message = truncateMessage(overlapMsg, maxConditionMessageLen)
	case !hasGuardrails:
		cond.Reason = workloadsv1.ReasonNoGuardrails
		cond.Message = noGuardrailsMsg
	}

	return cond
}

// truncateMessage caps msg at maxLen bytes on a UTF-8 rune boundary so that it fits within the CRD
// schema limit for metav1.Condition.Message.
func truncateMessage(msg string, maxLen int) string {
	const ellipsis = "..."
	if len(msg) <= maxLen {
		return msg
	}
	if maxLen <= len(ellipsis) {
		return ellipsis[:maxLen]
	}
	cut := maxLen - len(ellipsis)
	for cut > 0 && !utf8.RuneStart(msg[cut]) {
		cut--
	}
	return msg[:cut] + ellipsis
}

const (
	podNamespaceEnvVar      = "POD_NAMESPACE"
	defaultManagerNamespace = "workload-class-system"
)

// excludedManagerNamespace returns the controller manager's own namespace from POD_NAMESPACE
// (populated via the Kubernetes downward API), falling back to workload-class-system when unset.
func excludedManagerNamespace() string {
	if ns := strings.TrimSpace(os.Getenv(podNamespaceEnvVar)); ns != "" {
		return ns
	}
	return defaultManagerNamespace
}

// isExcludedSystemNamespace reports whether ns is excluded from the disruption validating webhook's
// namespaceSelector so evicting control-plane pods cannot deadlock node drains.
func isExcludedSystemNamespace(ns string) bool {
	switch ns {
	case "kube-system", "cert-manager", excludedManagerNamespace():
		return true
	default:
		return false
	}
}

// validateSpec validates the fields of the WorkloadClass spec that are not fully enforced by the
// CRD OpenAPI/CEL schema (semantic LabelSelector validation, valid weekday names, and IANA time zone
// database lookup), and acts as defense-in-depth for rules also checked at admission time (such as
// rejecting the 'Local' time zone).
func validateSpec(wc *workloadsv1.WorkloadClass) []string {
	var violations []string
	if isExcludedSystemNamespace(wc.Namespace) {
		violations = append(violations, fmt.Sprintf(
			"namespace %q is excluded from the disruption validating webhook; disruption policy cannot be enforced here",
			wc.Namespace))
	}
	if wc.Spec.PodSelector != nil {
		if _, err := metav1.LabelSelectorAsSelector(wc.Spec.PodSelector); err != nil {
			violations = append(violations, fmt.Sprintf("`podSelector` must be a valid label selector: %v", err))
		}
	}
	for _, dw := range wc.Spec.DisruptionPolicy.AllowedDisruptionWindows {
		if err := utils.WeekdaysValid(dw.DaysOfWeek); err != nil {
			violations = append(violations, fmt.Sprintf("disruption window '%s': %v", dw.Name, err))
		}
		if dw.TimeZone != "" && !utils.TimeZoneValid(dw.TimeZone) {
			violations = append(violations, fmt.Sprintf(
				"`timeZone` of disruption window '%s' must be a valid IANA time zone name other than 'Local', got '%s'",
				dw.Name, dw.TimeZone))
		}
	}
	return violations
}

// validateAgainstGuardrails returns the disruption constraints of the guardrails that the WorkloadClass violates.
//
// Guardrail names are deliberately omitted: guardrails are cluster-scoped, and users who can read the
// WorkloadClass status may not have access to them. Constraint limits across all guardrails are combined
// into the effective (strictest) limit—minimum MaxAllowedWindows, minimum MaxNonDisruptionDurationDays,
// and the intersection of restricting DaysOfWeek—so workload owners see a single actionable limit per field.
// Unset (zero-valued) guardrail constraints are not enforced.
func validateAgainstGuardrails(wc *workloadsv1.WorkloadClass, guardrails []workloadsv1.WorkloadClassGuardrail) []string {
	if len(guardrails) == 0 {
		return nil
	}

	var (
		effectiveDays  = utils.AllWeekdays()
		daysRestricted bool
		minWindows     int32
		minDuration    int32
	)
	for i := range guardrails {
		d := guardrails[i].Spec.Constraints.Disruption
		if len(d.DaysOfWeek) > 0 {
			daysRestricted = true
			allowed := sets.New(d.DaysOfWeek...)
			effectiveDays = slices.DeleteFunc(effectiveDays, func(day string) bool {
				return !allowed.Has(day)
			})
		}
		if d.MaxAllowedWindows > 0 && (minWindows == 0 || d.MaxAllowedWindows < minWindows) {
			minWindows = d.MaxAllowedWindows
		}
		if d.MaxNonDisruptionDurationDays > 0 && (minDuration == 0 || d.MaxNonDisruptionDurationDays < minDuration) {
			minDuration = d.MaxNonDisruptionDurationDays
		}
	}
	if !daysRestricted {
		effectiveDays = nil
	}

	var violations []string
	if daysRestricted && len(effectiveDays) == 0 {
		violations = append(violations, disjointDaysOfWeekMsg)
	}

	effective := workloadsv1.WorkloadClassGuardrail{
		Spec: workloadsv1.WorkloadClassGuardrailSpec{
			Constraints: workloadsv1.Constraints{
				Disruption: workloadsv1.Disruption{
					DaysOfWeek:                   effectiveDays,
					MaxAllowedWindows:            minWindows,
					MaxNonDisruptionDurationDays: minDuration,
				},
			},
		},
	}
	violations = append(violations, utils.GuardrailViolations(wc, &effective)...)
	return violations
}

// validateCapacityStrategy validates WorkloadClass.Spec.CapacityStrategy against the aggregated
// capacity constraints across all WorkloadClassGuardrails.
//
// It aggregates the most restrictive constraints (EnforcementMode, MinSpotRatio, and whether
// fallback to OnDemand is allowed) and checks:
//   - If CapacityStrategy is omitted (nil), validation fails when EnforcementMode is Required.
//   - When EnforcementMode is Required, CapacityStrategy.Type must be Spot and SpotRatio cannot be 0%.
//   - When EnforcementMode is Forbidden, CapacityStrategy.Type cannot be Spot.
//   - SpotRatio must be greater than or equal to the guardrail MinSpotRatio.
//   - FallbackAction cannot be FallbackToOnDemand when guardrails disallow fallback to OnDemand.
func validateCapacityStrategy(ctx context.Context, wc *workloadsv1.WorkloadClass, guardrails *workloadsv1.WorkloadClassGuardrailList) []string {
	if guardrails == nil || len(guardrails.Items) == 0 {
		return nil
	}

	var violations []string
	enforcementMode, minSpotRatioPct, allowFallback, err := guardrailCapacityConstraints(ctx, guardrails.Items)
	if err != nil {
		violations = append(violations, fmt.Sprintf("failed to parse guardrail parameters: %v", err))
	}

	if wc.Spec.CapacityStrategy == nil {
		if enforcementMode == workloadsv1.RequiredEnforcementMode {
			violations = append(violations, "capacityStrategy is required when guardrail enforcementMode is Required")
		}
		return violations
	}

	cs := wc.Spec.CapacityStrategy

	csType := cs.Type
	if csType == "" {
		csType = workloadsv1.SpotPlacementTypeSpot
	}

	spotRatio := 100
	spotRatioValid := true
	if csType == workloadsv1.SpotPlacementTypeOnDemand {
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

	fallbackAction := cs.FallbackAction
	if fallbackAction == "" {
		fallbackAction = workloadsv1.FallbackActionFail
	}

	switch enforcementMode {
	case workloadsv1.RequiredEnforcementMode:
		if csType != workloadsv1.SpotPlacementTypeSpot {
			violations = append(violations, fmt.Sprintf("capacityStrategy type %s is not allowed when guardrail enforcementMode is Required", csType))
		} else if spotRatioValid && spotRatio == 0 {
			violations = append(violations, "spotRatio cannot be 0% when guardrail enforcementMode is Required")
		}
	case workloadsv1.ForbiddenEnforcementMode:
		if csType == workloadsv1.SpotPlacementTypeSpot {
			violations = append(violations, fmt.Sprintf("capacityStrategy type %s is not allowed when guardrail enforcementMode is Forbidden", csType))
		}
	}

	if csType == workloadsv1.SpotPlacementTypeSpot && spotRatioValid && minSpotRatioPct > 0 && spotRatio < minSpotRatioPct {
		violations = append(violations, fmt.Sprintf("spotRatio %d%% is less than guardrail minSpotRatio %d%%", spotRatio, minSpotRatioPct))
	}

	if !allowFallback && fallbackAction == workloadsv1.FallbackActionFallbackToOnDemand {
		violations = append(violations, "fallback action FallbackToOnDemand is not allowed when guardrail disallows fallback to OnDemand")
	}

	return violations
}

// guardrailCapacityConstraints returns the most restrictive capacity strategy constraints from all WorkloadClassGuardrails.
// Capacity strategy constraints are: EnforcementMode, MinSpotRatio (as an integer percentage), and AllowFallbackToOnDemand.
// If there are no guardrails, default least-restrictive constraints (Allowed, 0, true) are returned.
func guardrailCapacityConstraints(ctx context.Context, guardrails []workloadsv1.WorkloadClassGuardrail) (workloadsv1.EnforcementMode, int, bool, error) {
	log := logf.FromContext(ctx)

	enforcementMode := workloadsv1.AllowedEnforcementMode
	minSpotRatioPct := 0
	allowFallback := true

	if len(guardrails) == 0 {
		log.Info("WorkloadClassGuardrailList is empty, returning default CapacityStrategy constraints")
		return enforcementMode, minSpotRatioPct, allowFallback, nil
	}

	var errs []error
	for _, g := range guardrails {
		if g.Spec.PluginConstraints == nil {
			continue
		}
		if err := applyPlacementCapacityConstraints(ctx, g.Name, g.Spec.PluginConstraints.Placement, &enforcementMode, &minSpotRatioPct, &allowFallback); err != nil {
			errs = append(errs, err)
		}
	}

	return enforcementMode, minSpotRatioPct, allowFallback, errors.Join(errs...)
}

// applyPlacementCapacityConstraints inspects the placement plugin constraints of a single WorkloadClassGuardrail,
// decodes any gke-spot-placement parameters, and updates the effective capacity constraints in-place to reflect
// the most restrictive settings seen so far:
//   - enforcementMode precedence: Forbidden > Required > Allowed
//   - minSpotRatioPct: highest minimum spot percentage (0 if enforcementMode is Forbidden)
//   - allowFallback: set to false if AllowFallbackToOnDemand is false or MaxFallbackRatio is 0 / "0%"
func applyPlacementCapacityConstraints(ctx context.Context, guardrailName string, placement []workloadsv1.PluginConstraint, enforcementMode *workloadsv1.EnforcementMode, minSpotRatioPct *int, allowFallback *bool) error {
	log := logf.FromContext(ctx)

	var errs []error
	for _, c := range placement {
		if c.Name != workloadsv1.PluginNameGKESpotPlacement || c.Parameters == nil || len(c.Parameters.Raw) == 0 {
			continue
		}

		params, err := utils.ParseGKESpotGuardrailParameters(c.Parameters.Raw)
		if err != nil {
			log.Error(err, "Failed to decode GKESpotGuardrailParameters", "guardrail", guardrailName)
			errs = append(errs, fmt.Errorf("guardrail %s: %w", guardrailName, err))
			continue
		}

		switch params.EnforcementMode {
		case "", workloadsv1.AllowedEnforcementMode:
		case workloadsv1.ForbiddenEnforcementMode:
			*enforcementMode = workloadsv1.ForbiddenEnforcementMode
			*minSpotRatioPct = 0
		case workloadsv1.RequiredEnforcementMode:
			if *enforcementMode != workloadsv1.ForbiddenEnforcementMode {
				*enforcementMode = workloadsv1.RequiredEnforcementMode
			}
		default:
			// Fail closed rather than treating an unknown mode as Allowed.
			errs = append(errs, fmt.Errorf("guardrail %s has invalid enforcementMode %q: must be one of Allowed, Required, Forbidden", guardrailName, params.EnforcementMode))
		}

		if params.MinSpotRatio != nil {
			parsed, err := utils.ParsePercentage(*params.MinSpotRatio)
			if err != nil {
				log.Error(err, "Failed to parse GKESpotGuardrailParameters minSpotRatio", "guardrail", guardrailName)
				errs = append(errs, fmt.Errorf("guardrail %s has invalid minSpotRatio %q: %w", guardrailName, *params.MinSpotRatio, err))
				continue
			}
			if *enforcementMode != workloadsv1.ForbiddenEnforcementMode && parsed > *minSpotRatioPct {
				*minSpotRatioPct = parsed
			}
		}

		if params.Fallback != nil {
			if params.Fallback.AllowFallbackToOnDemand != nil && !*params.Fallback.AllowFallbackToOnDemand {
				*allowFallback = false
			}
			if params.Fallback.MaxFallbackRatio != nil {
				mfr := params.Fallback.MaxFallbackRatio
				isZero := (mfr.Type == intstr.Int && mfr.IntVal == 0) || (mfr.Type == intstr.String && (mfr.StrVal == "0%" || mfr.StrVal == "0"))
				if isZero {
					*allowFallback = false
				}
			}
		}
	}

	return errors.Join(errs...)
}

// overlappingWorkloadClasses returns the other active WorkloadClasses in the same namespace whose
// PodSelector could select the same Pod as the WorkloadClass PodSelector, sorted by name.
//
// Overlap is symmetric: every WorkloadClass whose selector overlaps with another active WorkloadClass in
// the namespace is reported with ReasonSelectorOverlap. WorkloadClasses that are being deleted or have an
// invalid PodSelector are skipped; an invalid PodSelector is reported on the WorkloadClass that owns it.
//
// When the Namespace enforces a WorkloadClass (EnforcedClassLabel), that WorkloadClass governs every Pod in the
// namespace and PodSelectors are not used to match Pods, so no overlap is reported.
func (r *WorkloadClassReconciler) overlappingWorkloadClasses(
	ctx context.Context, wc *workloadsv1.WorkloadClass,
) ([]workloadsv1.WorkloadClass, error) {
	enforcedWC, err := utils.NamespaceEnforcedWorkloadClass(ctx, r.Client, wc.Namespace)
	if err != nil {
		return nil, err
	}
	if enforcedWC != nil {
		return nil, nil
	}

	workloadClasses := &workloadsv1.WorkloadClassList{}
	if err := r.List(ctx, workloadClasses, client.InNamespace(wc.Namespace)); err != nil {
		return nil, fmt.Errorf("failed to list WorkloadClasses: %w", err)
	}

	var matches []workloadsv1.WorkloadClass
	for _, other := range workloadClasses.Items {
		if other.Name == wc.Name || !other.DeletionTimestamp.IsZero() {
			continue
		}
		overlap, err := utils.SelectorsOverlap(wc.Spec.PodSelector, other.Spec.PodSelector)
		if err != nil {
			continue
		}
		if overlap {
			matches = append(matches, other)
		}
	}
	slices.SortFunc(matches, func(a, b workloadsv1.WorkloadClass) int {
		return strings.Compare(a.Name, b.Name)
	})
	return matches, nil
}

// selectorOverlapMessage returns a message listing the WorkloadClasses whose PodSelector overlaps
// with the PodSelector of the reconciled WorkloadClass, or an empty string if there are none.
// Names are sorted so the message does not depend on informer cache iteration order, and at most
// maxReportedOverlaps names are listed explicitly, followed by "and K more" if additional classes overlap.
func selectorOverlapMessage(overlapping []workloadsv1.WorkloadClass) string {
	if len(overlapping) == 0 {
		return ""
	}

	names := make([]string, 0, len(overlapping))
	for _, o := range overlapping {
		names = append(names, o.Name)
	}
	slices.Sort(names)

	limit := min(len(names), maxReportedOverlaps)
	listed := utils.QuotedList(names[:limit])
	if extra := len(names) - limit; extra > 0 {
		listed = fmt.Sprintf("%s, and %d more", listed, extra)
	}
	return fmt.Sprintf("`podSelector` must not select the same Pods as another WorkloadClass in the namespace, "+
		"but it overlaps with the `podSelector` of %s", listed)
}

// SetupWithManager sets up the controller with the Manager.
func (r *WorkloadClassReconciler) SetupWithManager(mgr ctrl.Manager) error {
	b := ctrl.NewControllerManagedBy(mgr).
		For(&workloadsv1.WorkloadClass{}).
		// Re-validate all WorkloadClasses when a guardrail spec changes, is created, or is deleted. Guardrail
		// status updates do not re-queue every WorkloadClass in the cluster.
		Watches(
			&workloadsv1.WorkloadClassGuardrail{},
			handler.EnqueueRequestsFromMapFunc(r.findWorkloadClassesToReconcile),
			builder.WithPredicates(predicate.GenerationChangedPredicate{}),
		).
		// A WorkloadClass being created, deleted, or changing its spec can change the best-match WorkloadClass of
		// Pods in its namespace, so every WorkloadClass in the namespace re-evaluates which Pods it governs.
		Watches(
			&workloadsv1.WorkloadClass{},
			handler.EnqueueRequestsFromMapFunc(r.findWorkloadClassesInObjectNamespace),
			builder.WithPredicates(predicate.GenerationChangedPredicate{}),
		).
		// Re-sync managed Per-Pod PDBs if they are modified or deleted externally.
		Owns(&policyv1.PodDisruptionBudget{}, builder.WithPredicates(predicate.GenerationChangedPredicate{})).
		// User-created PDBs take precedence: yield a Pod's PDB when a user PDB covers it, and reclaim it when the
		// user PDB is removed.
		Watches(
			&policyv1.PodDisruptionBudget{},
			handler.EnqueueRequestsFromMapFunc(r.findWorkloadClassesInObjectNamespace),
			builder.WithPredicates(userPDBPredicate()),
		).
		// Changing the namespace's enforced WorkloadClass changes which WorkloadClass governs every Pod in it.
		Watches(
			&corev1.Namespace{},
			handler.EnqueueRequestsFromMapFunc(r.findWorkloadClassesForNamespace),
			builder.WithPredicates(namespaceEnforcedClassPredicate()),
		).
		// Create, update, or delete a Pod's PDB as the Pod is created, relabeled, or deleted.
		Watches(
			&corev1.Pod{},
			handler.EnqueueRequestsFromMapFunc(r.findWorkloadClassesForPod),
			builder.WithPredicates(podPredicate()),
		)

	if r.LeaseTracker != nil {
		// Apply lease requests from the disruption webhook.
		b = b.WatchesRawSource(source.Channel(r.LeaseTracker.Events(), &handler.EnqueueRequestForObject{}))
	}

	return b.Named("workloadclass").Complete(r)
}

// findWorkloadClassesInObjectNamespace enqueues every WorkloadClass in the object's namespace.
func (r *WorkloadClassReconciler) findWorkloadClassesInObjectNamespace(ctx context.Context, obj client.Object) []reconcile.Request {
	return r.workloadClassRequestsInNamespace(ctx, obj.GetNamespace())
}

// findWorkloadClassesForNamespace enqueues every WorkloadClass in the Namespace.
func (r *WorkloadClassReconciler) findWorkloadClassesForNamespace(ctx context.Context, obj client.Object) []reconcile.Request {
	return r.workloadClassRequestsInNamespace(ctx, obj.GetName())
}

func (r *WorkloadClassReconciler) workloadClassRequestsInNamespace(ctx context.Context, namespace string) []reconcile.Request {
	workloadClasses := &workloadsv1.WorkloadClassList{}
	if err := r.List(ctx, workloadClasses, client.InNamespace(namespace)); err != nil {
		logf.FromContext(ctx).Error(err, "Failed to list WorkloadClasses", "namespace", namespace)
		return nil
	}

	requests := make([]reconcile.Request, 0, len(workloadClasses.Items))
	for _, wc := range workloadClasses.Items {
		requests = append(requests, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&wc)})
	}
	return requests
}

// findWorkloadClassesForPod enqueues the Pod's best-match WorkloadClass, the WorkloadClass that
// currently owns the Pod's PDB if it differs, and any WorkloadClass recorded as having suspended the
// Pod's safe-to-evict annotation so ownership changes trigger immediate restoration.
func (r *WorkloadClassReconciler) findWorkloadClassesForPod(ctx context.Context, obj client.Object) []reconcile.Request {
	pod, ok := obj.(*corev1.Pod)
	if !ok {
		return nil
	}

	names := map[string]bool{}
	if bestMatch, err := utils.FindBestMatchWorkloadClass(ctx, r.Client, nil, pod); err != nil {
		logf.FromContext(ctx).Error(err, "Failed to find WorkloadClass for Pod", "pod", pod.Name, "namespace", pod.Namespace)
	} else if bestMatch != nil {
		names[bestMatch.Name] = true
	}

	pdb := &policyv1.PodDisruptionBudget{}
	if err := r.Get(ctx, client.ObjectKey{Name: utils.PDBName(pod.Name), Namespace: pod.Namespace}, pdb); err == nil {
		if owner := metav1.GetControllerOf(pdb); owner != nil && owner.Kind == "WorkloadClass" {
			names[owner.Name] = true
		}
	}

	if suspendedBy := pod.Annotations[SafeToEvictSuspendedAnnotation]; suspendedBy != "" {
		names[suspendedBy] = true
	}

	requests := make([]reconcile.Request, 0, len(names))
	for name := range names {
		requests = append(requests, reconcile.Request{NamespacedName: client.ObjectKey{Name: name, Namespace: pod.Namespace}})
	}
	return requests
}

// podPredicate passes Pod creation and deletion, Pods starting to terminate or reaching a terminal phase,
// and Pod label changes. It ignores the controller's own update that sets the workloads.gke.io/pod-uid label.
func podPredicate() predicate.Funcs {
	return predicate.Funcs{
		CreateFunc:  func(event.CreateEvent) bool { return true },
		DeleteFunc:  func(event.DeleteEvent) bool { return true },
		GenericFunc: func(event.GenericEvent) bool { return false },
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldPod, okOld := e.ObjectOld.(*corev1.Pod)
			newPod, okNew := e.ObjectNew.(*corev1.Pod)
			if !okOld || !okNew {
				return false
			}
			if utils.IsPodActive(oldPod) != utils.IsPodActive(newPod) {
				return true
			}
			if newPod.Labels[utils.PodUIDLabel] != string(newPod.UID) && oldPod.Labels[utils.PodUIDLabel] == string(oldPod.UID) {
				// The workloads.gke.io/pod-uid label was removed or changed; restore it.
				return true
			}
			if oldPod.Annotations[SafeToEvictAnnotation] != newPod.Annotations[SafeToEvictAnnotation] {
				return true
			}
			if oldPod.Labels[utils.PodGroupLabel] != "" && newPod.Labels[utils.PodGroupLabel] != oldPod.Labels[utils.PodGroupLabel] {
				// The workloads.gke.io/pod-group label was removed or changed; restore it.
				return true
			}
			return !maps.Equal(labelsWithoutManagedLabels(oldPod.Labels), labelsWithoutManagedLabels(newPod.Labels))
		},
	}
}

func labelsWithoutManagedLabels(podLabels map[string]string) map[string]string {
	_, hasUID := podLabels[utils.PodUIDLabel]
	_, hasGroup := podLabels[utils.PodGroupLabel]
	if !hasUID && !hasGroup {
		return podLabels
	}
	filtered := maps.Clone(podLabels)
	delete(filtered, utils.PodUIDLabel)
	delete(filtered, utils.PodGroupLabel)
	return filtered
}

// userPDBPredicate passes events for PDBs that are not managed by a WorkloadClass.
func userPDBPredicate() predicate.Funcs {
	return predicate.NewPredicateFuncs(func(obj client.Object) bool {
		pdb, ok := obj.(*policyv1.PodDisruptionBudget)
		return ok && !utils.IsWorkloadClassManagedPDB(pdb)
	})
}

// namespaceEnforcedClassPredicate passes Namespace events that set, change, or remove the
// workloads.gke.io/enforced-class label.
func namespaceEnforcedClassPredicate() predicate.Funcs {
	return predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool {
			_, ok := e.Object.GetLabels()[workloadsv1.EnforcedClassLabel]
			return ok
		},
		UpdateFunc: func(e event.UpdateEvent) bool {
			return e.ObjectOld.GetLabels()[workloadsv1.EnforcedClassLabel] != e.ObjectNew.GetLabels()[workloadsv1.EnforcedClassLabel]
		},
		// Deleting a Namespace deletes its WorkloadClasses and PDBs.
		DeleteFunc:  func(event.DeleteEvent) bool { return false },
		GenericFunc: func(event.GenericEvent) bool { return false },
	}
}

func (r *WorkloadClassReconciler) findWorkloadClassesToReconcile(ctx context.Context, guardrail client.Object) []reconcile.Request {
	workloadClasses := &workloadsv1.WorkloadClassList{}
	if err := r.List(ctx, workloadClasses); err != nil {
		return nil
	}

	requests := make([]reconcile.Request, len(workloadClasses.Items))
	for i, item := range workloadClasses.Items {
		requests[i] = reconcile.Request{
			NamespacedName: client.ObjectKey{
				Name:      item.GetName(),
				Namespace: item.GetNamespace(),
			},
		}
	}
	return requests
}

func condition(generation int64, violations []string) metav1.Condition {
	condition := metav1.Condition{
		Type:               workloadsv1.ConditionTypeValidated,
		Status:             metav1.ConditionTrue,
		Reason:             workloadsv1.ReasonValidationPassed,
		Message:            validationPassedMsg,
		LastTransitionTime: metav1.Now(),
		ObservedGeneration: generation,
	}

	if len(violations) > 0 {
		condition.Status = metav1.ConditionFalse
		condition.Reason = workloadsv1.ReasonValidationFailed
		condition.Message = truncateMessage(strings.Join(violations, "; "), maxConditionMessageLen)
	}

	return condition
}
