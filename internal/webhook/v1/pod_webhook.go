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

package v1

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	gkev1 "github.com/gke-labs/workload-class/api/v1"
	"github.com/gke-labs/workload-class/internal/utils"
	workloadsv1alpha1 "sigs.k8s.io/workload-class/api/v1alpha1"
)

// podlog is for logging in this package.
var podlog = logf.Log.WithName("pod-resource")

// SetupPodWebhookWithManager registers the webhook for Pod in the manager.
//
// It also registers the informers that the webhook reads on every Pod admission, so that they start and sync with the
// manager rather than lazily on the first admission request.
func SetupPodWebhookWithManager(mgr ctrl.Manager) error {
	for _, obj := range []client.Object{
		&corev1.Namespace{},
		&corev1.Pod{},
		&corev1.Node{},
		&workloadsv1alpha1.WorkloadClass{},
		&workloadsv1alpha1.WorkloadClassGuardrail{},
		&gkev1.GKESpotPlacementPolicy{},
	} {
		if _, err := mgr.GetCache().GetInformer(context.Background(), obj, cache.BlockUntilSynced(false)); err != nil {
			return fmt.Errorf("failed to register informer for %T: %w", obj, err)
		}
	}
	return ctrl.NewWebhookManagedBy(mgr, &corev1.Pod{}).
		WithDefaulter(&PodPlacementDefaulter{
			Client:   mgr.GetClient(),
			Recorder: mgr.GetEventRecorder("pod-placement-webhook"),
		}).
		WithDefaulterCustomPath("/mutate-pod-placement").
		Complete()
}

// +kubebuilder:webhook:path=/mutate-pod-placement,mutating=true,failurePolicy=ignore,sideEffects=NoneOnDryRun,groups="",resources=pods,verbs=create,versions=v1,name=mpod-placement.workloads.gke.io,admissionReviewVersions=v1
// +kubebuilder:rbac:groups="",resources=nodes,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=pods;namespaces,verbs=get;list;watch
// +kubebuilder:rbac:groups="";events.k8s.io,resources=events,verbs=create;patch
// +kubebuilder:rbac:groups=workloads.x-k8s.io,resources=workloadclasses;workloadclassguardrails,verbs=get;list;watch
// +kubebuilder:rbac:groups=workloads.gke.io,resources=gkespotplacementpolicies,verbs=get;list;watch

// PodPlacementDefaulter mutates Pods on creation based on their best-matching WorkloadClass placement policy.
type PodPlacementDefaulter struct {
	Client   client.Client
	Recorder events.EventRecorder
}

// Default applies GKE placement only when the governing WorkloadClass explicitly references
// an attached GKESpotPlacementPolicy. Unresolved, invalid or stale policies fail open so that
// this plugin never blocks Pod creation or claims another provider's workload.
func (d *PodPlacementDefaulter) Default(ctx context.Context, pod *corev1.Pod) error {
	log := podlog.WithValues("pod", podName(pod), "namespace", pod.Namespace)
	wc, err := utils.BestMatchWorkloadClass(ctx, d.Client, pod)
	if err != nil {
		log.Error(err, "Failed to look up WorkloadClass for Pod")
		return nil
	}
	if !utils.IsGKESpotManaged(wc) {
		return nil
	}
	log = log.WithValues("workloadClass", wc.Name)
	for _, condition := range []string{workloadsv1alpha1.ConditionTypePlacementValidated, workloadsv1alpha1.ConditionTypePlacementPluginAttached} {
		if !currentAndTrue(wc.Status.Conditions, condition, wc.Generation) {
			log.V(1).Info("WorkloadClass placement is not ready", "condition", condition)
			return nil
		}
	}

	name := wc.Spec.InfrastructureProfileRef.Name
	log = log.WithValues("gkeSpotPlacementPolicy", name)
	policy := &gkev1.GKESpotPlacementPolicy{}
	if err := d.Client.Get(ctx, client.ObjectKey{Name: name}, policy); err != nil {
		log.Error(err, "Failed to get GKESpotPlacementPolicy")
		return nil
	}
	// Editing a policy does not change the WorkloadClass generation. Do not apply a new
	// policy spec until its controller has validated that generation against guardrails.
	if !policy.DeletionTimestamp.IsZero() || !currentAndTrue(policy.Status.Conditions, workloadsv1alpha1.ConditionTypeValidated, policy.Generation) {
		log.V(1).Info("GKESpotPlacementPolicy is not ready")
		return nil
	}
	if err := d.mutatePodPlacement(ctx, pod, wc, policy); err != nil {
		log.Error(err, "Failed to compute Pod placement")
		return nil
	}
	log.V(1).Info("Mutated Pod placement", "targetSpot", utils.IsPodTargetedForSpot(pod))
	return nil
}

func currentAndTrue(conditions []metav1.Condition, name string, generation int64) bool {
	c := meta.FindStatusCondition(conditions, name)
	return c != nil && c.Status == metav1.ConditionTrue && c.ObservedGeneration == generation
}

// mutatePodPlacement applies Spot or On-Demand placement to the Pod based on the WorkloadClass
// CapacityStrategy and its GKESpotPlacementPolicy:
//   - Type OnDemand: the Pod is pinned to On-Demand nodes.
//   - Reversion None + FallbackToOnDemand + workload already in fallback: the Pod stays on On-Demand.
//   - SpotRatio < 100%: the Pod is placed on Spot while the existing Spot count is below SpotRatio of the
//     workload's Pods (including this one); otherwise it is placed on On-Demand.
//   - Otherwise the Pod targets Spot, either strictly (Fail) or preferentially (FallbackToOnDemand). A
//     FallbackToOnDemand Pod is downgraded to Fail when the workload is in fallback and a guardrail
//     maxFallbackRatio would be exceeded (see fallbackBudgetExhausted).
func (d *PodPlacementDefaulter) mutatePodPlacement(ctx context.Context, pod *corev1.Pod, wlc *workloadsv1alpha1.WorkloadClass, spotPolicy *gkev1.GKESpotPlacementPolicy) error {
	cs := wlc.Spec.CapacityStrategy

	// wlc comes from the informer cache, so defaults are applied to locals rather than written back into it.
	csType := cs.Type
	if csType == "" {
		csType = workloadsv1alpha1.SpotPlacementTypeSpot
	}
	if csType == workloadsv1alpha1.SpotPlacementTypeOnDemand {
		mutateForOnDemand(pod)
		return nil
	}

	spotRatio, err := utils.SpotRatioPercent(cs.SpotRatio)
	if err != nil {
		return err
	}
	if spotRatio == 0 {
		mutateForOnDemand(pod)
		return nil
	}

	fallbackAction := cs.Action
	if fallbackAction == "" {
		fallbackAction = workloadsv1alpha1.FallbackActionFail
	}

	reversionAction := spotPolicy.Spec.Reversion.Action
	if reversionAction == "" {
		reversionAction = gkev1.NoneReversionAction
	}

	var (
		counts       existingPodCounts
		countsLoaded bool
		countsErr    error
	)
	getCounts := func() (existingPodCounts, error) {
		if !countsLoaded {
			counts, countsErr = d.countWorkloadClassPods(ctx, pod, wlc, spotPolicy)
			countsLoaded = true
		}
		return counts, countsErr
	}

	// If reversion action is None and the workload has already fallen back to On-Demand,
	// keep new/recreated Pods on On-Demand permanently after fallback.
	if reversionAction == gkev1.NoneReversionAction &&
		fallbackAction == workloadsv1alpha1.FallbackActionFallbackToOnDemand {
		inFallback := currentAndTrue(wlc.Status.Conditions, workloadsv1alpha1.ConditionTypeInFallback, wlc.Generation)
		if !inFallback {
			c, err := getCounts()
			if err != nil {
				// Fail open: admit the Pod unmodified rather than guess the fallback state.
				return fmt.Errorf("failed to list Pods to determine fallback state: %w", err)
			}
			inFallback = c.fallback > 0
		}
		if inFallback {
			mutateForOnDemand(pod)
			return nil
		}
	}

	if spotRatio < 100 {
		c, err := getCounts()
		if err != nil {
			// Fail open: zero-valued counts would always choose Spot, so admit the Pod unmodified instead.
			return fmt.Errorf("failed to list Pods to compute Spot ratio: %w", err)
		}
		if !utils.ShouldUseSpot(c.effectiveSpot, c.total, spotRatio) {
			mutateForOnDemand(pod)
			return nil
		}
	}

	// Guardrail maxFallbackRatio: once the workload is in fallback and the On-Demand budget is used up, new
	// Pods must wait for Spot rather than add to the fallback footprint.
	if fallbackAction == workloadsv1alpha1.FallbackActionFallbackToOnDemand && d.fallbackBudgetExhausted(ctx, pod, wlc, getCounts) {
		fallbackAction = workloadsv1alpha1.FallbackActionFail
	}

	mutateForSpot(pod, fallbackAction, spotPolicy)
	return nil
}

// podName returns the Pod's name, or its generateName prefix if the name is not yet assigned.
func podName(pod *corev1.Pod) string {
	if pod.Name != "" {
		return pod.Name
	}
	return pod.GenerateName
}
