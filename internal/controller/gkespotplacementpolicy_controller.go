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
	"strings"
	"unicode/utf8"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	workloadsv1alpha1 "sigs.k8s.io/workload-class/api/v1alpha1"

	gkev1 "github.com/gke-labs/workload-class/api/v1"
	"github.com/gke-labs/workload-class/internal/utils"
)

// GKESpotPlacementPolicyReconciler reconciles a GKESpotPlacementPolicy object
type GKESpotPlacementPolicyReconciler struct {
	client.Client
	// APIReader bypasses the informer cache for conflict-retry reads (e.g. mgr.GetAPIReader()).
	APIReader client.Reader
	Scheme    *runtime.Scheme
}

// +kubebuilder:rbac:groups=workloads.gke.io,resources=gkespotplacementpolicies,verbs=get;list;watch
// +kubebuilder:rbac:groups=workloads.gke.io,resources=gkespotplacementpolicies/status,verbs=update
// +kubebuilder:rbac:groups=workloads.x-k8s.io,resources=workloadclasses;workloadclassguardrails,verbs=get;list;watch
// +kubebuilder:rbac:groups=workloads.x-k8s.io,resources=workloadclasses/status,verbs=update

// Reconcile validates the policy, then publishes attachment and placement validation together
// for each WorkloadClass referencing it. Never write the core controller's Validated condition.
func (r *GKESpotPlacementPolicyReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	policy := &gkev1.GKESpotPlacementPolicy{}
	err := r.Get(ctx, req.NamespacedName, policy)
	if err != nil && !apierrors.IsNotFound(err) {
		return ctrl.Result{}, err
	}
	if apierrors.IsNotFound(err) || !policy.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, r.updateReferences(ctx, req.Name, nil, nil)
	}
	guardrails := &workloadsv1alpha1.WorkloadClassGuardrailList{}
	if err := r.List(ctx, guardrails); err != nil {
		return ctrl.Result{}, err
	}
	violations, _ := validateSpotPolicyAgainstGuardrails(policy, guardrails.Items)
	if policy.Spec.CustomComputeClass != "" && len(policy.Spec.FallbackAllowedMachineFamilies) > 0 {
		// Persisted policies can predate this CEL rule.
		violations = append(violations, "fallbackAllowedMachineFamilies cannot be used with customComputeClass")
	}
	validated := validationCondition(workloadsv1alpha1.ConditionTypeValidated, policy.Generation, violations, len(guardrails.Items))
	// A concurrent change or deletion must not attach the old policy. Its watch event requeues us.
	current := false
	err = utils.RetryOnConflictWithReader(r.Client, r.APIReader, func(c client.Client) error {
		latest := &gkev1.GKESpotPlacementPolicy{}
		if err := c.Get(ctx, req.NamespacedName, latest); err != nil {
			return err
		}
		if latest.Generation != policy.Generation || latest.UID != policy.UID || !latest.DeletionTimestamp.IsZero() {
			return nil
		}
		if meta.SetStatusCondition(&latest.Status.Conditions, validated) {
			if err := c.Status().Update(ctx, latest); err != nil {
				return err
			}
		}
		current = true
		return nil
	})
	if err != nil || !current {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	return ctrl.Result{}, r.updateReferences(ctx, req.Name, &validated, guardrails.Items)
}

const policyMessagePrefix = "GKESpotPlacementPolicy "

func attachmentCondition(name string, validated *metav1.Condition) metav1.Condition {
	cond := metav1.Condition{Type: workloadsv1alpha1.ConditionTypePlacementPluginAttached,
		Status: metav1.ConditionFalse, Reason: workloadsv1alpha1.ReasonPluginResolutionFailed}
	prefix := fmt.Sprintf(policyMessagePrefix+"'%s' ", name)
	switch {
	case validated == nil:
		cond.Message = prefix + "not found"
	case validated.Status != metav1.ConditionTrue:
		cond.Message = conditionMessage(prefix + "is invalid: " + validated.Message)
	default:
		cond.Status, cond.Reason, cond.Message = metav1.ConditionTrue, workloadsv1alpha1.ReasonProfileResolved, prefix+"attached"
	}
	return cond
}

func validationCondition(typ string, generation int64, violations []string, guardrails int) metav1.Condition {
	cond := metav1.Condition{Type: typ, ObservedGeneration: generation, Status: metav1.ConditionTrue,
		Reason: workloadsv1alpha1.ReasonValidationPassed, Message: "GKE Spot placement satisfies guardrail constraints"}
	switch {
	case len(violations) > 0:
		cond.Status = metav1.ConditionFalse
		cond.Reason = workloadsv1alpha1.ReasonValidationFailed
		cond.Message = conditionMessage(strings.Join(violations, "; "))
	case guardrails == 0:
		cond.Reason = workloadsv1alpha1.ReasonNoGuardrails
		cond.Message = "No guardrails to validate against"
	}
	return cond
}

// Keep long guardrail errors within the metav1.Condition message limit.
func conditionMessage(msg string) string {
	const limit = 32768
	if len(msg) <= limit {
		return msg
	}
	cut := limit - 3
	for !utf8.RuneStart(msg[cut]) {
		cut--
	}
	return msg[:cut] + "..."
}

func (r *GKESpotPlacementPolicyReconciler) updateReferences(ctx context.Context, name string, validated *metav1.Condition, guardrails []workloadsv1alpha1.WorkloadClassGuardrail) error {
	classes := &workloadsv1alpha1.WorkloadClassList{}
	if err := r.List(ctx, classes); err != nil {
		return err
	}
	references := func(wc *workloadsv1alpha1.WorkloadClass) bool {
		ref := wc.Spec.InfrastructureProfileRef
		return wc.DeletionTimestamp.IsZero() && utils.ReferencesGKESpotPlacementPolicy(ref) && ref.Name == name
	}
	attachment := attachmentCondition(name, validated)
	var errs []error
	for i := range classes.Items {
		wc := &classes.Items[i]
		if !references(wc) {
			continue
		}
		err := utils.UpdateWorkloadClassStatus(ctx, r.Client, r.APIReader, wc, func(latest *workloadsv1alpha1.WorkloadClass) bool {
			if !references(latest) {
				return false
			}
			attachment.ObservedGeneration = latest.Generation
			placement := placementCondition(ctx, latest, attachment, guardrails)
			changed := meta.SetStatusCondition(&latest.Status.Conditions, attachment)
			return meta.SetStatusCondition(&latest.Status.Conditions, placement) || changed
		})
		if err := client.IgnoreNotFound(err); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func placementCondition(ctx context.Context, wc *workloadsv1alpha1.WorkloadClass, attachment metav1.Condition, guardrails []workloadsv1alpha1.WorkloadClassGuardrail) metav1.Condition {
	violations := validateCapacityStrategy(ctx, wc, guardrails)
	if wc.Spec.PodSelector != nil {
		if _, err := metav1.LabelSelectorAsSelector(wc.Spec.PodSelector); err != nil {
			violations = append(violations, "invalid podSelector: "+err.Error())
		}
	}
	if attachment.Status != metav1.ConditionTrue {
		violations = append(violations, attachment.Message)
	}
	return validationCondition(workloadsv1alpha1.ConditionTypePlacementValidated, wc.Generation, violations, len(guardrails))
}

// A concurrent status patch by the core controller can drop an attachment even without a
// spec change. Repair just the placement conditions, without watching readiness or fallback churn.
func placementStatusChanged(e event.UpdateEvent) bool {
	before, ok := e.ObjectOld.(*workloadsv1alpha1.WorkloadClass)
	if !ok {
		return false
	}
	after, ok := e.ObjectNew.(*workloadsv1alpha1.WorkloadClass)
	if !ok {
		return false
	}
	for _, typ := range []string{workloadsv1alpha1.ConditionTypePlacementPluginAttached, workloadsv1alpha1.ConditionTypePlacementValidated} {
		old := meta.FindStatusCondition(before.Status.Conditions, typ)
		next := meta.FindStatusCondition(after.Status.Conditions, typ)
		if old != nil && (next == nil || *old != *next) {
			return true
		}
	}
	return false
}

// SetupWithManager sets up the controller with the Manager.
func (r *GKESpotPlacementPolicyReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&gkev1.GKESpotPlacementPolicy{}, builder.WithPredicates(gkeSpotPlacementPolicyPredicate())).
		Watches(
			&workloadsv1alpha1.WorkloadClass{},
			handler.EnqueueRequestsFromMapFunc(r.enqueueIfReferencesSpotPolicy),
			builder.WithPredicates(predicate.Or(predicate.GenerationChangedPredicate{}, predicate.Funcs{UpdateFunc: placementStatusChanged})),
		).
		Watches(
			&workloadsv1alpha1.WorkloadClassGuardrail{},
			handler.EnqueueRequestsFromMapFunc(r.findSpotPoliciesToReconcile),
			builder.WithPredicates(predicate.GenerationChangedPredicate{}),
		).
		Named("gkespotplacementpolicy").
		Complete(r)
}

func (r *GKESpotPlacementPolicyReconciler) enqueueIfReferencesSpotPolicy(ctx context.Context, obj client.Object) []reconcile.Request {
	wc, ok := obj.(*workloadsv1alpha1.WorkloadClass)
	if !ok {
		return nil
	}

	infraProfileRef := wc.Spec.InfrastructureProfileRef
	if !utils.ReferencesGKESpotPlacementPolicy(infraProfileRef) {
		return nil
	}

	return []reconcile.Request{{NamespacedName: client.ObjectKey{Name: infraProfileRef.Name}}}
}

func (r *GKESpotPlacementPolicyReconciler) findSpotPoliciesToReconcile(ctx context.Context, _ client.Object) []reconcile.Request {
	policies := &gkev1.GKESpotPlacementPolicyList{}
	if err := r.List(ctx, policies); err != nil {
		logf.FromContext(ctx).Error(err, "Failed to list GKESpotPlacementPolicies for guardrail change")
		return nil
	}

	requests := make([]reconcile.Request, len(policies.Items))
	for i, item := range policies.Items {
		requests[i] = reconcile.Request{
			NamespacedName: client.ObjectKey{
				Name: item.GetName(),
			},
		}
	}
	return requests
}
