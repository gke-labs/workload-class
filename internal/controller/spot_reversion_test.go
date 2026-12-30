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
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	workloadsv1alpha1 "sigs.k8s.io/workload-class/api/v1alpha1"

	gkev1 "github.com/gke-labs/workload-class/api/v1"
	"github.com/gke-labs/workload-class/internal/utils"
)

// fallbackPodAt returns a Spot-targeted, controller-owned Pod on the On-Demand node that started at startTime.
func fallbackPodAt(name string, startTime time.Time) *corev1.Pod {
	pod := newWorkloadPod(name, "ondemand-node-1", startTime)
	pod.Spec.Tolerations = []corev1.Toleration{{
		Key: utils.SpotLabelKey, Operator: corev1.TolerationOpEqual, Value: utils.SpotLabelValue, Effect: corev1.TaintEffectNoSchedule,
	}}
	return pod
}

func spotPodAt(name string, startTime time.Time) *corev1.Pod {
	pod := newWorkloadPod(name, "spot-node-1", startTime)
	pod.Spec.Tolerations = fallbackPodAt("", startTime).Spec.Tolerations
	return pod
}

// maxFallbackGuardrail returns a WorkloadClassGuardrail whose gke-spot-placement constraint sets
// reversion.maxFallbackDuration.
func maxFallbackGuardrail(name, maxFallbackDuration string) *workloadsv1alpha1.WorkloadClassGuardrail {
	raw := fmt.Sprintf(`{"reversion":{"maxFallbackDuration":%q}}`, maxFallbackDuration)
	return &workloadsv1alpha1.WorkloadClassGuardrail{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: workloadsv1alpha1.WorkloadClassGuardrailSpec{
			Constraints: workloadsv1alpha1.Constraints{
				Placement: []workloadsv1alpha1.PluginConstraint{{
					Name:       gkev1.PluginNameGKESpotPlacement,
					Parameters: &apiextensionsv1.JSON{Raw: []byte(raw)},
				}},
			},
		},
	}
}

func remainingPodNames(t *testing.T, c client.Client) []string {
	t.Helper()
	podList := &corev1.PodList{}
	if err := c.List(context.Background(), podList, client.InNamespace("default")); err != nil {
		t.Fatalf("failed to list Pods: %v", err)
	}
	names := make([]string, 0, len(podList.Items))
	for _, p := range podList.Items {
		names = append(names, p.Name)
	}
	slices.Sort(names)
	return names
}

func TestReconcileSpotReversion(t *testing.T) {
	scheme := newGKESpotScheme()
	utilruntime.Must(policyv1.AddToScheme(scheme))

	// Friday, 15:00 UTC.
	now := time.Date(2026, 9, 18, 15, 0, 0, 0, time.UTC)
	hourAgo := now.Add(-time.Hour)
	active := gkev1.SpotReversionPolicy{Action: gkev1.ActiveReversionAction}
	activeNoFloor := gkev1.SpotReversionPolicy{Action: gkev1.ActiveReversionAction, MinDurationOnFallback: &metav1.Duration{Duration: 0}}

	testCases := []struct {
		name string
		cs   *workloadsv1alpha1.CapacityStrategy
		// reversion is the policy's reversion; nil means no policy.
		reversion *gkev1.SpotReversionPolicy
		// guardrails are added to the cluster; used for maxFallbackDuration.
		guardrails []client.Object
		// rejectWith, if set, makes every eviction fail with this error.
		rejectWith    error
		pods          []client.Object
		wantRemaining []string
		wantRequeue   time.Duration
		// wantEvictAttempts is only checked when rejectWith is set.
		wantEvictAttempts int
	}{
		{
			name: "Active with 100% spotRatio evicts fallback Pods and keeps Spot Pods",
			cs:   fallbackCS("100%"), reversion: &activeNoFloor,
			pods:          []client.Object{spotPodAt("spot-1", hourAgo), fallbackPodAt("fallback-1", hourAgo)},
			wantRemaining: []string{"spot-1"},
		},
		{
			name: "Active does not evict Pods placed on On-Demand on purpose (no Spot targeting)",
			cs:   fallbackCS("100%"), reversion: &activeNoFloor,
			pods:          []client.Object{onDemandPod("intentional-od-1", "ondemand-node-1"), fallbackPodAt("fallback-1", hourAgo)},
			wantRemaining: []string{"intentional-od-1"},
		},
		{
			name: "default 5m floor skips a recently fallen-back Pod and requeues for the remainder",
			cs:   fallbackCS("100%"), reversion: &active,
			pods:          []client.Object{fallbackPodAt("young", now.Add(-2*time.Minute)), fallbackPodAt("mature", now.Add(-10*time.Minute))},
			wantRemaining: []string{"young"},
			wantRequeue:   3 * time.Minute,
		},
		{
			name: "explicit 0s minDurationOnFallback evicts immediately",
			cs:   fallbackCS("100%"), reversion: &activeNoFloor,
			pods:          []client.Object{fallbackPodAt("just-bound", now.Add(-5*time.Second))},
			wantRemaining: []string{},
		},
		{
			name: "explicit minDurationOnFallback is honored",
			cs:   fallbackCS("100%"),
			reversion: &gkev1.SpotReversionPolicy{
				Action: gkev1.ActiveReversionAction, MinDurationOnFallback: &metav1.Duration{Duration: 30 * time.Minute},
			},
			pods:          []client.Object{fallbackPodAt("young", now.Add(-10*time.Minute)), fallbackPodAt("mature", now.Add(-45*time.Minute))},
			wantRemaining: []string{"young"},
			wantRequeue:   20 * time.Minute,
		},
		{
			name: "Active with 80% spotRatio evicts only enough fallback Pods to reach 80%",
			cs:   fallbackCS("80%"), reversion: &activeNoFloor,
			pods: []client.Object{
				spotPodAt("spot-1", hourAgo), spotPodAt("spot-2", hourAgo), spotPodAt("spot-3", hourAgo),
				fallbackPodAt("fallback-older", now.Add(-2*time.Hour)), fallbackPodAt("fallback-newer", hourAgo),
			},
			// 3/5 < 80% -> evict the oldest fallback Pod; 4/5 >= 80% -> stop.
			wantRemaining: []string{"fallback-newer", "spot-1", "spot-2", "spot-3"},
		},
		{
			name: "Pending Spot-targeted Pods count as Spot, so a scale-up does not trigger evictions",
			cs:   fallbackCS("50%"), reversion: &activeNoFloor,
			pods: []client.Object{
				spotPodAt("spot-1", hourAgo), fallbackPodAt("fallback-1", hourAgo),
				spotTargetedPod("pending-1", ""), spotTargetedPod("pending-2", ""),
			},
			// (1 spot + 2 pending) / 4 = 75% >= 50% -> nothing to do.
			wantRemaining: []string{"fallback-1", "pending-1", "pending-2", "spot-1"},
		},
		{
			name: "Active skips Pods without a controller owner",
			cs:   fallbackCS("100%"), reversion: &activeNoFloor,
			pods: func() []client.Object {
				bare := fallbackPodAt("bare", hourAgo)
				bare.OwnerReferences = nil
				return []client.Object{bare, fallbackPodAt("owned", hourAgo)}
			}(),
			wantRemaining: []string{"bare"},
		},
		{
			name: "Lazy does not evict",
			cs:   fallbackCS("100%"), reversion: &gkev1.SpotReversionPolicy{Action: gkev1.LazyReversionAction},
			pods:          []client.Object{fallbackPodAt("fallback-1", hourAgo)},
			wantRemaining: []string{"fallback-1"},
		},
		{
			name: "None does not evict",
			cs:   fallbackCS("100%"), reversion: &gkev1.SpotReversionPolicy{Action: gkev1.NoneReversionAction},
			pods:          []client.Object{fallbackPodAt("fallback-1", hourAgo)},
			wantRemaining: []string{"fallback-1"},
		},
		{
			name:          "no policy does not evict",
			cs:            fallbackCS("100%"),
			pods:          []client.Object{fallbackPodAt("fallback-1", hourAgo)},
			wantRemaining: []string{"fallback-1"},
		},
		{
			name: "FallbackAction Fail does not evict",
			cs:   &workloadsv1alpha1.CapacityStrategy{Action: workloadsv1alpha1.FallbackActionFail}, reversion: &activeNoFloor,
			pods:          []client.Object{fallbackPodAt("stray", hourAgo)},
			wantRemaining: []string{"stray"},
		},
		{
			name: "maxFallbackDuration forces eviction under Lazy once a Pod is over the limit",
			cs:   fallbackCS("100%"), reversion: &gkev1.SpotReversionPolicy{Action: gkev1.LazyReversionAction},
			guardrails:    []client.Object{maxFallbackGuardrail("default", "1h")},
			pods:          []client.Object{fallbackPodAt("over-limit", now.Add(-2*time.Hour)), fallbackPodAt("under-limit", now.Add(-30*time.Minute))},
			wantRemaining: []string{"under-limit"},
			wantRequeue:   30 * time.Minute,
		},
		{
			name: "new guardrail invalidating the policy blocks eviction before detachment",
			cs:   fallbackCS("100%"),
			reversion: &gkev1.SpotReversionPolicy{
				Action: gkev1.ActiveReversionAction, MinDurationOnFallback: &metav1.Duration{Duration: 30 * time.Minute},
			},
			guardrails:    []client.Object{maxFallbackGuardrail("default", "10m")},
			pods:          []client.Object{fallbackPodAt("fallback-1", now.Add(-15*time.Minute))},
			wantRemaining: []string{"fallback-1"},
		},
		{
			name: "maxFallbackDuration forces eviction even when the Spot share is already met",
			cs:   fallbackCS("50%"), reversion: &activeNoFloor,
			guardrails: []client.Object{maxFallbackGuardrail("default", "1h")},
			// 3 of 4 on Spot satisfies 50%; the over-limit fallback Pod is evicted anyway.
			pods: []client.Object{
				spotPodAt("spot-1", hourAgo), spotPodAt("spot-2", hourAgo), spotPodAt("spot-3", hourAgo),
				fallbackPodAt("over-limit", now.Add(-2*time.Hour)),
			},
			wantRemaining: []string{"spot-1", "spot-2", "spot-3"},
		},
		{
			name: "Active under the Spot share met requeues for maxFallbackDuration of the oldest fallback Pod",
			cs:   fallbackCS("50%"), reversion: &activeNoFloor,
			guardrails: []client.Object{maxFallbackGuardrail("default", "1h")},
			pods: []client.Object{
				spotPodAt("spot-1", hourAgo), spotPodAt("spot-2", hourAgo), spotPodAt("spot-3", hourAgo),
				fallbackPodAt("under-limit", now.Add(-40*time.Minute)),
			},
			wantRemaining: []string{"spot-1", "spot-2", "spot-3", "under-limit"},
			wantRequeue:   20 * time.Minute,
		},
		{
			name: "maxFallbackDuration never forces eviction under None",
			cs:   fallbackCS("100%"), reversion: &gkev1.SpotReversionPolicy{Action: gkev1.NoneReversionAction},
			guardrails:    []client.Object{maxFallbackGuardrail("default", "1h")},
			pods:          []client.Object{fallbackPodAt("over-limit", now.Add(-2*time.Hour))},
			wantRemaining: []string{"over-limit"},
		},
		{
			name: "maxFallbackDuration never forces eviction under an unset (None) reversion action",
			cs:   fallbackCS("100%"), reversion: &gkev1.SpotReversionPolicy{},
			guardrails:    []client.Object{maxFallbackGuardrail("default", "1h")},
			pods:          []client.Object{fallbackPodAt("over-limit", now.Add(-2*time.Hour))},
			wantRemaining: []string{"over-limit"},
		},
		{
			name: "the strictest maxFallbackDuration across guardrails applies",
			cs:   fallbackCS("100%"), reversion: &gkev1.SpotReversionPolicy{Action: gkev1.LazyReversionAction},
			guardrails:    []client.Object{maxFallbackGuardrail("lenient", "4h"), maxFallbackGuardrail("strict", "20m")},
			pods:          []client.Object{fallbackPodAt("fallback-1", now.Add(-30*time.Minute))},
			wantRemaining: []string{},
		},
		{
			name: "forced eviction skips Pods without a controller owner",
			cs:   fallbackCS("100%"), reversion: &gkev1.SpotReversionPolicy{Action: gkev1.LazyReversionAction},
			guardrails: []client.Object{maxFallbackGuardrail("default", "10m")},
			pods: func() []client.Object {
				bare := fallbackPodAt("bare", hourAgo)
				bare.OwnerReferences = nil
				return []client.Object{bare}
			}(),
			wantRemaining: []string{"bare"},
		},
		{
			name: "terminating fallback Pods count as in-flight Spot replacements, so evictions do not cascade",
			cs:   fallbackCS("20%"), reversion: &activeNoFloor,
			pods: func() []client.Object {
				// Evicted by a previous reconcile; its replacement has not been created yet.
				evicted := fallbackPodAt("fallback-0", now.Add(-3*time.Hour))
				deleting := metav1.NewTime(now)
				evicted.DeletionTimestamp = &deleting
				evicted.Finalizers = []string{"test/keep"}
				return []client.Object{
					evicted,
					fallbackPodAt("fallback-1", hourAgo), fallbackPodAt("fallback-2", hourAgo),
					fallbackPodAt("fallback-3", hourAgo), fallbackPodAt("fallback-4", hourAgo),
				}
			}(),
			// 1 in-flight replacement out of 5 Pods meets 20%: nothing more to evict.
			wantRemaining: []string{"fallback-0", "fallback-1", "fallback-2", "fallback-3", "fallback-4"},
		},
		{
			name: "PDB rejection inside the disruption window retries after evictionRetryDelay",
			cs:   fallbackCS("100%"), reversion: &activeNoFloor,
			rejectWith:        apierrors.NewTooManyRequestsError("Cannot evict pod as it would violate the pod's disruption budget."),
			pods:              []client.Object{fallbackPodAt("fallback-1", hourAgo), fallbackPodAt("fallback-2", hourAgo)},
			wantRemaining:     []string{"fallback-1", "fallback-2"},
			wantRequeue:       evictionRetryDelay,
			wantEvictAttempts: 2,
		},
		{
			name: "webhook rejection retries without bypassing admission",
			cs:   fallbackCS("100%"), reversion: &activeNoFloor,
			rejectWith:    apierrors.NewForbidden(corev1.Resource("pods"), "fallback-1", nil),
			pods:          []client.Object{fallbackPodAt("fallback-1", hourAgo)},
			wantRemaining: []string{"fallback-1"},
			wantRequeue:   evictionRetryDelay, wantEvictAttempts: 1,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			wc := newManagedWC(tc.cs)
			var policy *gkev1.GKESpotPlacementPolicy
			if tc.reversion != nil {
				policy = newPolicy(*tc.reversion)
			}

			objects := append([]client.Object{spotNode("spot-node-1", true, false), onDemandNodeObj.DeepCopy(), wc}, tc.pods...)
			objects = append(objects, tc.guardrails...)
			evictAttempts := 0
			builder := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objects...)
			if tc.rejectWith != nil {
				builder = builder.WithInterceptorFuncs(interceptor.Funcs{
					SubResourceCreate: func(ctx context.Context, c client.Client, subResourceName string, obj client.Object, subResource client.Object, opts ...client.SubResourceCreateOption) error {
						if subResourceName == "eviction" {
							evictAttempts++
							return tc.rejectWith
						}
						return c.SubResource(subResourceName).Create(ctx, obj, subResource, opts...)
					},
				})
			}
			c := builder.Build()
			r := &GKESpotPlacementReconciler{Client: c, Scheme: scheme}

			pods, err := r.classifyWorkloadPods(context.Background(), wc, nil)
			if err != nil {
				t.Fatalf("classifyWorkloadPods() unexpected error: %v", err)
			}

			requeue, err := r.reconcileSpotReversion(context.Background(), wc, policy, pods, now)
			if err != nil {
				t.Fatalf("reconcileSpotReversion() unexpected error: %v", err)
			}
			if requeue != tc.wantRequeue {
				t.Errorf("requeue = %v, want %v", requeue, tc.wantRequeue)
			}
			if tc.rejectWith != nil && evictAttempts != tc.wantEvictAttempts {
				t.Errorf("eviction attempts = %d, want %d", evictAttempts, tc.wantEvictAttempts)
			}
			if got := remainingPodNames(t, c); !slices.Equal(got, tc.wantRemaining) {
				t.Errorf("remaining Pods = %v, want %v", got, tc.wantRemaining)
			}
		})
	}
}

func TestReconcileSpotReversion_SkipsMatchingReservationNodes(t *testing.T) {
	scheme := newGKESpotScheme()
	utilruntime.Must(policyv1.AddToScheme(scheme))
	now := time.Date(2026, 9, 18, 15, 0, 0, 0, time.UTC)
	twoHoursAgo := now.Add(-2 * time.Hour)

	wc := newManagedWC(fallbackCS("100%"))
	policy := newPolicy(gkev1.SpotReversionPolicy{
		Action:                gkev1.ActiveReversionAction,
		MinDurationOnFallback: &metav1.Duration{Duration: 0},
	})
	policy.Spec.FallbackReservation = &gkev1.FallbackReservationPolicy{Name: "ml-a3-res", Project: "host-proj"}

	resNode := &corev1.Node{ObjectMeta: metav1.ObjectMeta{
		Name: "res-node-1",
		Labels: map[string]string{
			utils.ReservationAffinityLabelKey: utils.ReservationAffinitySpecificValue,
			utils.ReservationNameLabelKey:     "ml-a3-res",
			utils.ReservationProjectLabelKey:  "host-proj",
		},
	}}
	resPod := newWorkloadPod("reserved-1", "res-node-1", twoHoursAgo)
	resPod.Spec.Tolerations = fallbackPodAt("", twoHoursAgo).Spec.Tolerations
	odPod := fallbackPodAt("ondemand-1", twoHoursAgo)

	c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&workloadsv1alpha1.WorkloadClass{}).
		WithObjects(spotNode("spot-node-1", true, false), onDemandNodeObj.DeepCopy(), resNode, wc, policy, maxFallbackGuardrail("g-max", "30m"), resPod, odPod).
		Build()
	r := &GKESpotPlacementReconciler{Client: c, Scheme: scheme}

	pods, err := r.reconcileFallbackState(context.Background(), wc, policy)
	if err != nil {
		t.Fatalf("reconcileFallbackState() error: %v", err)
	}
	if _, err := r.reconcileSpotReversion(context.Background(), wc, policy, pods, now); err != nil {
		t.Fatalf("reconcileSpotReversion() error: %v", err)
	}
	// Plain On-Demand pod is evicted back to Spot; prepaid reservation pod stays untouched.
	if got := remainingPodNames(t, c); !slices.Equal(got, []string{"reserved-1"}) {
		t.Fatalf("remaining Pods = %v, want [reserved-1]", got)
	}
	// Once only the prepaid reservation pod remains, InFallback flips to False.
	if _, err := r.reconcileFallbackState(context.Background(), wc, policy); err != nil {
		t.Fatalf("second reconcileFallbackState() error: %v", err)
	}
	if got := inFallbackStatus(t, c, wc); got != metav1.ConditionFalse {
		t.Errorf("InFallback = %q, want False when only prepaid reservation Pods remain", got)
	}
}

func TestReversionSkipsNamespacesExcludedFromPodPlacement(t *testing.T) {
	scheme := newGKESpotScheme()
	utilruntime.Must(policyv1.AddToScheme(scheme))
	now := time.Now().UTC()
	for _, ns := range []string{"kube-system", "cert-manager", "workload-class-system", "gke-spot-system"} {
		t.Run(ns, func(t *testing.T) {
			wc := newManagedWC(fallbackCS("100%"))
			wc.Namespace = ns
			pod := fallbackPodAt("fallback-1", now.Add(-time.Hour))
			pod.Namespace = ns
			policy := newPolicy(gkev1.SpotReversionPolicy{Action: gkev1.ActiveReversionAction})
			pods := workloadPods{active: 1, fallback: []corev1.Pod{*pod}}
			// Both Active and forced reversion would otherwise evict this Pod.
			c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(pod, wc, policy,
				spotNode("spot-node-1", true, false), maxFallbackGuardrail("guardrail", "30m")).Build()
			r := &GKESpotPlacementReconciler{Client: c, Scheme: scheme}
			if _, err := r.reconcileSpotReversion(t.Context(), wc, policy, pods, now); err != nil {
				t.Fatal(err)
			}
			if err := c.Get(t.Context(), client.ObjectKeyFromObject(pod), &corev1.Pod{}); err != nil {
				t.Errorf("expected fallback Pod to remain in excluded namespace: %v", err)
			}
		})
	}
}

func TestReconcile_ReversionGatedOnSpotCapacity(t *testing.T) {
	scheme := newGKESpotScheme()
	utilruntime.Must(policyv1.AddToScheme(scheme))
	hourAgo := time.Now().Add(-time.Hour)
	activeNoFloor := gkev1.SpotReversionPolicy{Action: gkev1.ActiveReversionAction, MinDurationOnFallback: &metav1.Duration{Duration: 0}}

	testCases := []struct {
		name          string
		spotAvailable bool
		wantRemaining []string
	}{
		{name: "Spot unavailable: no evictions", spotAvailable: false, wantRemaining: []string{"fallback-1"}},
		{name: "Spot available: fallback Pod evicted", spotAvailable: true, wantRemaining: []string{}},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			wc := newManagedWC(fallbackCS("100%"))
			objects := []client.Object{spotNodeObj.DeepCopy(), onDemandNodeObj.DeepCopy(), wc, newPolicy(activeNoFloor), fallbackPodAt("fallback-1", hourAgo)}
			if tc.spotAvailable {
				objects = append(objects, autoscalerStatusConfigMap(`
nodeGroups:
- name: gke-cluster-spot-pool-grp
  health:
    status: Healthy
  scaleUp:
    status: NoActivity
`))
			} else {
				objects = append(objects, autoscalerStatusConfigMap(`
nodeGroups:
- name: gke-cluster-spot-pool-grp
  health:
    status: Healthy
  scaleUp:
    status: Backoff
    backoffInfo:
      errorCode: ZONE_RESOURCE_POOL_EXHAUSTED
`))
			}
			c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objects...).WithStatusSubresource(wc).Build()
			r := &GKESpotPlacementReconciler{Client: c, Scheme: scheme}

			if _, err := r.Reconcile(context.Background(), reconcile.Request{NamespacedName: client.ObjectKeyFromObject(wc)}); err != nil {
				t.Fatalf("Reconcile() unexpected error: %v", err)
			}
			if got := remainingPodNames(t, c); !slices.Equal(got, tc.wantRemaining) {
				t.Errorf("remaining Pods = %v, want %v", got, tc.wantRemaining)
			}
			if got := inFallbackStatus(t, c, wc); got != metav1.ConditionTrue {
				t.Errorf("InFallback = %q, want True (set before reversion ran)", got)
			}
		})
	}
}

func TestFindWorkloadClassesForGuardrail(t *testing.T) {
	scheme := newGKESpotScheme()

	fallbackWC := newManagedWC(fallbackCS("100%"))
	failWC := newManagedWC(&workloadsv1alpha1.CapacityStrategy{Action: workloadsv1alpha1.FallbackActionFail})
	failWC.Name = "fail-wc"

	r := &GKESpotPlacementReconciler{
		Client: fake.NewClientBuilder().WithScheme(scheme).WithObjects(fallbackWC, failWC).Build(),
		Scheme: scheme,
	}

	g := maxFallbackGuardrail("default", "1h")
	reqs := r.findWorkloadClassesForGuardrail(context.Background(), g)
	if len(reqs) != 1 || reqs[0].Name != fallbackWC.Name || reqs[0].Namespace != fallbackWC.Namespace {
		t.Errorf("expected a single reconcile request for %s/%s, got %v", fallbackWC.Namespace, fallbackWC.Name, reqs)
	}

	if reqs := r.findWorkloadClassesForGuardrail(context.Background(), nil); len(reqs) != 0 {
		t.Errorf("expected 0 reconcile requests for nil object, got %d", len(reqs))
	}
}

func TestReconcile_TracksFallbackButSkipsReversionWhenDisruptionInvalid(t *testing.T) {
	scheme := newGKESpotScheme()
	utilruntime.Must(policyv1.AddToScheme(scheme))

	atGen := func(c metav1.Condition, gen int64) metav1.Condition {
		c.ObservedGeneration = gen
		return c
	}
	for name, conds := range map[string][]metav1.Condition{
		"MaintenanceAllowed=False": {
			atGen(trueCondition(workloadsv1alpha1.ConditionTypeValidated), 2),
			atGen(metav1.Condition{Type: workloadsv1alpha1.ConditionTypeMaintenanceAllowed, Status: metav1.ConditionFalse}, 2),
			atGen(trueCondition(workloadsv1alpha1.ConditionTypePlacementValidated), 2),
			atGen(trueCondition(workloadsv1alpha1.ConditionTypePlacementPluginAttached), 2),
		},
		"MaintenanceAllowed is stale": {
			atGen(trueCondition(workloadsv1alpha1.ConditionTypeValidated), 2),
			atGen(trueCondition(workloadsv1alpha1.ConditionTypeMaintenanceAllowed), 1),
			atGen(trueCondition(workloadsv1alpha1.ConditionTypePlacementValidated), 2),
			atGen(trueCondition(workloadsv1alpha1.ConditionTypePlacementPluginAttached), 2),
		},
		"Validated=False": {
			atGen(trueCondition(workloadsv1alpha1.ConditionTypeMaintenanceAllowed), 2),
			atGen(metav1.Condition{Type: workloadsv1alpha1.ConditionTypeValidated, Status: metav1.ConditionFalse, Reason: workloadsv1alpha1.ReasonValidationFailed}, 2),
			atGen(trueCondition(workloadsv1alpha1.ConditionTypePlacementValidated), 2),
			atGen(trueCondition(workloadsv1alpha1.ConditionTypePlacementPluginAttached), 2),
		},
		// The disruption policy was edited (generation 2) and has not been re-validated yet.
		"Validated=True for an older generation": {
			atGen(trueCondition(workloadsv1alpha1.ConditionTypeMaintenanceAllowed), 2),
			atGen(metav1.Condition{Type: workloadsv1alpha1.ConditionTypeValidated, Status: metav1.ConditionTrue, Reason: workloadsv1alpha1.ReasonValidationPassed}, 1),
			atGen(trueCondition(workloadsv1alpha1.ConditionTypePlacementValidated), 2),
			atGen(trueCondition(workloadsv1alpha1.ConditionTypePlacementPluginAttached), 2),
		},
	} {
		t.Run(name, func(t *testing.T) {
			testSkipsReversionWhenDisruptionInvalid(t, scheme, conds)
		})
	}
}

func testSkipsReversionWhenDisruptionInvalid(t *testing.T, scheme *runtime.Scheme, conds []metav1.Condition) {
	wc := newManagedWC(fallbackCS("100%"))
	wc.Generation = 2
	wc.Spec.InfrastructureProfileRef = gkePolicyRef()
	wc.Status.Conditions = conds
	policy := &gkev1.GKESpotPlacementPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "spot-policy"},
		Spec: gkev1.GKESpotPlacementPolicySpec{
			Reversion: gkev1.SpotReversionPolicy{
				Action:                gkev1.ActiveReversionAction,
				MinDurationOnFallback: &metav1.Duration{Duration: 0},
			},
		},
		Status: gkev1.GKESpotPlacementPolicyStatus{
			Conditions: []metav1.Condition{
				{Type: workloadsv1alpha1.ConditionTypeValidated, Status: metav1.ConditionTrue, Reason: workloadsv1alpha1.ReasonValidationPassed},
			},
		},
	}
	spotNode := spotNodeObj.DeepCopy()
	spotNode.Status.Conditions = []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}
	odNode := onDemandNodeObj.DeepCopy()
	fbPod := fallbackPodAt("fallback-1", time.Now().UTC().Add(-time.Hour))
	var evictAttempts int
	fc := fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(&workloadsv1alpha1.WorkloadClass{}).
		WithObjects(wc, policy, spotNode, odNode, fbPod).
		WithInterceptorFuncs(interceptor.Funcs{
			SubResourceCreate: func(ctx context.Context, c client.Client, sub string, obj client.Object, subObj client.Object, opts ...client.SubResourceCreateOption) error {
				if sub == "eviction" {
					evictAttempts++
				}
				return nil
			},
		}).Build()

	r := &GKESpotPlacementReconciler{Client: fc, Scheme: scheme}
	if _, err := r.Reconcile(t.Context(), reconcile.Request{NamespacedName: client.ObjectKeyFromObject(wc)}); err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	if evictAttempts != 0 {
		t.Errorf("evictAttempts = %d, want 0 when Validated is not True for the current generation", evictAttempts)
	}
	gotWC := &workloadsv1alpha1.WorkloadClass{}
	if err := fc.Get(t.Context(), client.ObjectKeyFromObject(wc), gotWC); err != nil {
		t.Fatalf("Get(wc) error = %v", err)
	}
	condFound := false
	for _, c := range gotWC.Status.Conditions {
		if c.Type == workloadsv1alpha1.ConditionTypeInFallback && c.Status == metav1.ConditionTrue {
			condFound = true
		}
	}
	if !condFound {
		t.Errorf("expected InFallback=True to remain tracked while Validated=False, got conditions %+v", gotWC.Status.Conditions)
	}
}

func TestReconcileSpotReversion_ReturnsSpotCapacityErrors(t *testing.T) {
	scheme := newGKESpotScheme()
	utilruntime.Must(policyv1.AddToScheme(scheme))
	now := time.Date(2026, 9, 18, 15, 0, 0, 0, time.UTC)

	wc := newManagedWC(fallbackCS("100%"))
	c := fake.NewClientBuilder().WithScheme(scheme).
		WithObjects(spotNode("spot-node-1", true, false), onDemandNodeObj.DeepCopy(), wc, fallbackPodAt("fallback-1", now.Add(-time.Hour))).
		WithInterceptorFuncs(interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*corev1.ConfigMap); ok {
				return errors.New("apiserver unavailable")
			}
			return c.Get(ctx, key, obj, opts...)
		}}).Build()
	r := &GKESpotPlacementReconciler{Client: c, Scheme: scheme}

	pods, err := r.classifyWorkloadPods(context.Background(), wc, nil)
	if err != nil {
		t.Fatalf("classifyWorkloadPods() unexpected error: %v", err)
	}
	policy := newPolicy(gkev1.SpotReversionPolicy{Action: gkev1.ActiveReversionAction})
	if _, err := r.reconcileSpotReversion(context.Background(), wc, policy, pods, now); err == nil {
		t.Errorf("reconcileSpotReversion() error = nil, want the Spot capacity check error")
	}
	if got := remainingPodNames(t, c); !slices.Equal(got, []string{"fallback-1"}) {
		t.Errorf("remaining Pods = %v, want [fallback-1]", got)
	}
}

func TestGuardrailMaxFallbackDuration(t *testing.T) {
	guardrail := func(name string, constraints ...workloadsv1alpha1.PluginConstraint) *workloadsv1alpha1.WorkloadClassGuardrail {
		return &workloadsv1alpha1.WorkloadClassGuardrail{
			ObjectMeta: metav1.ObjectMeta{Name: name},
			Spec:       workloadsv1alpha1.WorkloadClassGuardrailSpec{Constraints: workloadsv1alpha1.Constraints{Placement: constraints}},
		}
	}
	constraint := func(plugin, raw string) workloadsv1alpha1.PluginConstraint {
		return workloadsv1alpha1.PluginConstraint{Name: plugin, Parameters: &apiextensionsv1.JSON{Raw: []byte(raw)}}
	}
	dur := func(d time.Duration) *time.Duration { return &d }

	testCases := []struct {
		name       string
		guardrails []client.Object
		want       *time.Duration
	}{
		{name: "no guardrails", want: nil},
		{
			name:       "guardrail without maxFallbackDuration",
			guardrails: []client.Object{guardrail("g", constraint(gkev1.PluginNameGKESpotPlacement, `{"enforcementMode":"Allowed"}`))},
			want:       nil,
		},
		{
			name: "malformed entry does not hide valid limit",
			guardrails: []client.Object{
				guardrail("bad", constraint(gkev1.PluginNameGKESpotPlacement, `{"reversion":{"bogus":true}}`)),
				maxFallbackGuardrail("good", "2h"),
			},
			want: dur(2 * time.Hour),
		},
		{
			name: "negative maxFallbackDuration is not a valid limit",
			guardrails: []client.Object{
				maxFallbackGuardrail("negative", "-1h"),
				maxFallbackGuardrail("good", "3h"),
			},
			want: dur(3 * time.Hour),
		},
		{
			name: "entries for other plugins are ignored",
			guardrails: []client.Object{guardrail("other",
				constraint("other-placement-plugin", `{"reversion":{"maxFallbackDuration":"1m"}}`),
				constraint(gkev1.PluginNameGKESpotPlacement, `{"reversion":{"maxFallbackDuration":"1h"}}`),
			)},
			want: dur(time.Hour),
		},
		{
			name:       "0s is a valid (strictest) limit",
			guardrails: []client.Object{maxFallbackGuardrail("zero", "0s"), maxFallbackGuardrail("lenient", "1h")},
			want:       dur(0),
		},
		{
			name:       "the strictest limit across guardrails wins",
			guardrails: []client.Object{maxFallbackGuardrail("lenient", "4h"), maxFallbackGuardrail("strict", "20m")},
			want:       dur(20 * time.Minute),
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			policy := newPolicy(gkev1.SpotReversionPolicy{Action: gkev1.LazyReversionAction})
			guardrails := make([]workloadsv1alpha1.WorkloadClassGuardrail, len(tc.guardrails))
			for i, obj := range tc.guardrails {
				guardrails[i] = *obj.(*workloadsv1alpha1.WorkloadClassGuardrail)
			}
			_, got := validateSpotPolicyAgainstGuardrails(policy, guardrails)
			switch {
			case got == nil && tc.want == nil:
			case got == nil || tc.want == nil || *got != *tc.want:
				t.Errorf("maxFallbackDuration = %v, want %v", fmtDuration(got), fmtDuration(tc.want))
			}
		})
	}
}

func fmtDuration(d *time.Duration) string {
	if d == nil {
		return "<nil>"
	}
	return d.String()
}
