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
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	workloadsv1alpha1 "sigs.k8s.io/workload-class/api/v1alpha1"

	gkev1 "github.com/gke-labs/workload-class/api/v1"
	"github.com/gke-labs/workload-class/internal/utils"
)

var (
	spotNodeObj     = &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "spot-node-1", Labels: map[string]string{utils.SpotLabelKey: utils.SpotLabelValue}}}
	onDemandNodeObj = &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "ondemand-node-1"}}
)

// spotTargetedPod returns a Pod carrying the Spot toleration (as mutated by the webhook for Spot), scheduled on nodeName.
func spotTargetedPod(name, nodeName string) *corev1.Pod {
	pod := newWorkloadPod(name, nodeName, time.Now().Add(-time.Hour))
	pod.Spec.Tolerations = []corev1.Toleration{{
		Key: utils.SpotLabelKey, Operator: corev1.TolerationOpEqual, Value: utils.SpotLabelValue, Effect: corev1.TaintEffectNoSchedule,
	}}
	return pod
}

func inFallbackTrue() metav1.Condition {
	return metav1.Condition{Type: workloadsv1alpha1.ConditionTypeInFallback, Status: metav1.ConditionTrue, Reason: workloadsv1alpha1.ReasonFallbackActive}
}

func setPluginPending(wc *workloadsv1alpha1.WorkloadClass) {
	meta.SetStatusCondition(&wc.Status.Conditions, metav1.Condition{
		Type: workloadsv1alpha1.ConditionTypePlacementPluginAttached, Status: metav1.ConditionFalse, Reason: workloadsv1alpha1.ReasonPluginPending,
	})
	meta.SetStatusCondition(&wc.Status.Conditions, metav1.Condition{
		Type: workloadsv1alpha1.ConditionTypePlacementValidated, Status: metav1.ConditionFalse, Reason: workloadsv1alpha1.ReasonValidationFailed,
	})
}

// inFallbackStatus returns the persisted InFallback status for the WorkloadClass, or "" if absent.
func inFallbackStatus(t *testing.T, c client.Client, wc *workloadsv1alpha1.WorkloadClass) metav1.ConditionStatus {
	t.Helper()
	latest := &workloadsv1alpha1.WorkloadClass{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(wc), latest); err != nil {
		t.Fatalf("failed to get WorkloadClass: %v", err)
	}
	cond := meta.FindStatusCondition(latest.Status.Conditions, workloadsv1alpha1.ConditionTypeInFallback)
	if cond == nil {
		return ""
	}
	return cond.Status
}

func TestReconcile_InFallback(t *testing.T) {
	scheme := newGKESpotScheme()
	none := gkev1.SpotReversionPolicy{Action: gkev1.NoneReversionAction}
	lazy := gkev1.SpotReversionPolicy{Action: gkev1.LazyReversionAction}

	testCases := []struct {
		name string
		cs   *workloadsv1alpha1.CapacityStrategy
		// reversion is the policy's reversion; nil means no policy object exists.
		reversion *gkev1.SpotReversionPolicy
		// reservation is the policy's FallbackReservation (only used when reversion is set).
		reservation *gkev1.FallbackReservationPolicy
		// mutatePolicy mutates the policy (only used when reversion is set).
		mutatePolicy func(p *gkev1.GKESpotPlacementPolicy)
		mutateWC     func(wc *workloadsv1alpha1.WorkloadClass)
		pods         []client.Object
		// want is the expected persisted InFallback status; "" means absent.
		want metav1.ConditionStatus
	}{
		{
			name: "Spot-targeted Pod on an On-Demand node sets InFallback=True",
			cs:   fallbackCS("100%"), reversion: &lazy,
			pods: []client.Object{spotTargetedPod("spot-1", "spot-node-1"), spotTargetedPod("fallback-1", "ondemand-node-1")},
			want: metav1.ConditionTrue,
		},
		{
			name: "no fallback Pods sets InFallback=False",
			cs:   fallbackCS("100%"), reversion: &lazy,
			pods: []client.Object{spotTargetedPod("spot-1", "spot-node-1")},
			want: metav1.ConditionFalse,
		},
		{
			// E.g. a preempted Spot node that was deleted before its Pods finished terminating.
			name: "Spot-targeted Pod on a node missing from the cache is not fallback",
			cs:   fallbackCS("100%"), reversion: &none,
			pods: []client.Object{spotTargetedPod("preempted-1", "deleted-spot-node")},
			want: metav1.ConditionFalse,
		},
		{
			name: "Spot-targeted Pod on a matching FallbackReservation node is not fallback",
			cs:   fallbackCS("100%"), reversion: &lazy,
			reservation: &gkev1.FallbackReservationPolicy{Name: "ml-a3-res"},
			pods: []client.Object{
				&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "res-node-1", Labels: map[string]string{
					utils.ReservationAffinityLabelKey: utils.ReservationAffinitySpecificValue,
					utils.ReservationNameLabelKey:     "ml-a3-res",
				}}},
				spotTargetedPod("reserved-1", "res-node-1"),
			},
			want: metav1.ConditionFalse,
		},
		{
			name: "Spot-targeted Pod on a non-matching reservation node is fallback",
			cs:   fallbackCS("100%"), reversion: &lazy,
			reservation: &gkev1.FallbackReservationPolicy{Name: "ml-a3-res"},
			pods: []client.Object{
				&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "res-node-1", Labels: map[string]string{
					utils.ReservationAffinityLabelKey: utils.ReservationAffinitySpecificValue,
					utils.ReservationNameLabelKey:     "other-res",
				}}},
				spotTargetedPod("reserved-1", "res-node-1"),
			},
			want: metav1.ConditionTrue,
		},
		{
			name: "Pods placed on On-Demand to meet SpotRatio are not fallback",
			cs:   fallbackCS("50%"), reversion: &none,
			pods: []client.Object{spotTargetedPod("spot-1", "spot-node-1"), onDemandPod("ratio-od-1", "ondemand-node-1")},
			want: metav1.ConditionFalse,
		},
		{
			name: "scale-up with Pending Pods does not register as fallback",
			cs:   fallbackCS("80%"), reversion: &none,
			pods: []client.Object{
				spotTargetedPod("spot-1", "spot-node-1"), onDemandPod("ratio-od-1", "ondemand-node-1"),
				spotTargetedPod("pending-1", ""), spotTargetedPod("pending-2", ""),
			},
			want: metav1.ConditionFalse,
		},
		{
			name: "None latches InFallback=True while the workload has active Pods",
			cs:   fallbackCS("100%"), reversion: &none,
			mutateWC: func(wc *workloadsv1alpha1.WorkloadClass) {
				wc.Status.Conditions = append(wc.Status.Conditions, inFallbackTrue())
			},
			pods: []client.Object{onDemandPod("pinned-od-1", "ondemand-node-1")},
			want: metav1.ConditionTrue,
		},
		{
			name: "unset reversion action defaults to None and latches",
			cs:   fallbackCS("100%"), reversion: &gkev1.SpotReversionPolicy{},
			mutateWC: func(wc *workloadsv1alpha1.WorkloadClass) {
				wc.Status.Conditions = append(wc.Status.Conditions, inFallbackTrue())
			},
			pods: []client.Object{onDemandPod("pinned-od-1", "ondemand-node-1")},
			want: metav1.ConditionTrue,
		},
		{
			name: "None releases the latch when the workload scales to zero",
			cs:   fallbackCS("100%"), reversion: &none,
			mutateWC: func(wc *workloadsv1alpha1.WorkloadClass) {
				wc.Status.Conditions = append(wc.Status.Conditions, inFallbackTrue())
			},
			want: metav1.ConditionFalse,
		},
		{
			name: "Lazy clears InFallback once no fallback Pods remain",
			cs:   fallbackCS("100%"), reversion: &lazy,
			mutateWC: func(wc *workloadsv1alpha1.WorkloadClass) {
				wc.Status.Conditions = append(wc.Status.Conditions, inFallbackTrue())
			},
			pods: []client.Object{spotTargetedPod("spot-1", "spot-node-1")},
			want: metav1.ConditionFalse,
		},
		{
			name: "without a profile ref another provider’s fallback is untouched",
			cs:   fallbackCS("100%"),
			mutateWC: func(wc *workloadsv1alpha1.WorkloadClass) {
				wc.Spec.InfrastructureProfileRef = nil
				wc.Status.Conditions = []metav1.Condition{
					{Type: workloadsv1alpha1.ConditionTypePlacementValidated, Status: metav1.ConditionTrue, Reason: workloadsv1alpha1.ReasonNoGuardrails},
					inFallbackTrue(),
				}
			},
			pods: []client.Object{onDemandPod("od-1", "ondemand-node-1")},
			want: metav1.ConditionTrue,
		},
		{
			// The policy was deleted before the policy controller detached the WorkloadClass. It must not be treated
			// as unreferenced (Lazy, without a FallbackReservation).
			name: "missing referenced policy removes the condition, releasing a None latch",
			cs:   fallbackCS("100%"),
			mutateWC: func(wc *workloadsv1alpha1.WorkloadClass) {
				wc.Status.Conditions = append(wc.Status.Conditions, inFallbackTrue())
			},
			pods: []client.Object{onDemandPod("od-1", "ondemand-node-1")},
			want: "",
		},
		{
			name: "referenced policy being deleted removes the condition",
			cs:   fallbackCS("100%"), reversion: &none,
			mutatePolicy: func(p *gkev1.GKESpotPlacementPolicy) {
				now := metav1.Now()
				p.DeletionTimestamp = &now
				p.Finalizers = []string{"test/finalizer"}
			},
			mutateWC: func(wc *workloadsv1alpha1.WorkloadClass) {
				wc.Status.Conditions = append(wc.Status.Conditions, inFallbackTrue())
			},
			pods: []client.Object{onDemandPod("pinned-od-1", "ondemand-node-1")},
			want: "",
		},
		{
			name: "referenced policy failing validation removes the condition",
			cs:   fallbackCS("100%"), reversion: &none,
			mutatePolicy: func(p *gkev1.GKESpotPlacementPolicy) {
				p.Status.Conditions[0].Status = metav1.ConditionFalse
				p.Status.Conditions[0].Reason = workloadsv1alpha1.ReasonValidationFailed
			},
			mutateWC: func(wc *workloadsv1alpha1.WorkloadClass) {
				wc.Status.Conditions = append(wc.Status.Conditions, inFallbackTrue())
			},
			pods: []client.Object{onDemandPod("pinned-od-1", "ondemand-node-1")},
			want: "",
		},
		{
			// A policy edit (e.g. to Lazy) that has not been validated yet must not release a None latch.
			name: "referenced policy edited but not validated yet keeps a None latch",
			cs:   fallbackCS("100%"), reversion: &lazy,
			mutatePolicy: func(p *gkev1.GKESpotPlacementPolicy) {
				p.Generation = 2
				p.Status.Conditions[0].ObservedGeneration = 1
			},
			mutateWC: func(wc *workloadsv1alpha1.WorkloadClass) {
				wc.Status.Conditions = append(wc.Status.Conditions, inFallbackTrue())
			},
			pods: []client.Object{spotTargetedPod("spot-1", "spot-node-1")},
			want: metav1.ConditionTrue,
		},
		{
			name: "referenced policy without a Validated condition yet does not set the condition",
			cs:   fallbackCS("100%"), reversion: &lazy,
			mutatePolicy: func(p *gkev1.GKESpotPlacementPolicy) {
				p.Status.Conditions = nil
			},
			pods: []client.Object{spotTargetedPod("fallback-1", "ondemand-node-1")},
			want: "",
		},
		{
			name: "FallbackAction Fail removes the condition",
			cs:   &workloadsv1alpha1.CapacityStrategy{Action: workloadsv1alpha1.FallbackActionFail}, reversion: &none,
			mutateWC: func(wc *workloadsv1alpha1.WorkloadClass) {
				wc.Status.Conditions = append(wc.Status.Conditions, inFallbackTrue())
			},
			want: "",
		},
		{
			name: "Type OnDemand removes the condition",
			cs:   &workloadsv1alpha1.CapacityStrategy{Type: workloadsv1alpha1.SpotPlacementTypeOnDemand, Action: workloadsv1alpha1.FallbackActionFallbackToOnDemand}, reversion: &none,
			mutateWC: func(wc *workloadsv1alpha1.WorkloadClass) {
				wc.Status.Conditions = append(wc.Status.Conditions, inFallbackTrue())
			},
			want: "",
		},
		{
			name: "SpotRatio 0% removes the condition",
			cs:   fallbackCS("0%"), reversion: &none,
			mutateWC: func(wc *workloadsv1alpha1.WorkloadClass) {
				wc.Status.Conditions = append(wc.Status.Conditions, inFallbackTrue())
			},
			want: "",
		},
		{
			name: "foreign profile fallback is untouched",
			cs:   fallbackCS("100%"), reversion: &none,
			mutateWC: func(wc *workloadsv1alpha1.WorkloadClass) {
				wc.Spec.InfrastructureProfileRef = &workloadsv1alpha1.InfrastructureProfileReference{Kind: "KarpenterSpotPolicy", Name: "k"}
				wc.Status.Conditions = append(wc.Status.Conditions, inFallbackTrue())
			},
			want: metav1.ConditionTrue,
		},
		{
			name: "guardrail violation (not validated) removes the condition, releasing a None latch",
			cs:   fallbackCS("100%"), reversion: &none,
			mutateWC: func(wc *workloadsv1alpha1.WorkloadClass) {
				meta.SetStatusCondition(&wc.Status.Conditions, metav1.Condition{
					Type: workloadsv1alpha1.ConditionTypePlacementValidated, Status: metav1.ConditionFalse, Reason: workloadsv1alpha1.ReasonValidationFailed,
				})
				wc.Status.Conditions = append(wc.Status.Conditions, inFallbackTrue())
			},
			pods: []client.Object{onDemandPod("pinned-od-1", "ondemand-node-1")},
			want: "",
		},
		{
			name: "policy not attached (resolution failed) removes the condition",
			cs:   fallbackCS("100%"), reversion: &none,
			mutateWC: func(wc *workloadsv1alpha1.WorkloadClass) {
				meta.SetStatusCondition(&wc.Status.Conditions, metav1.Condition{
					Type: workloadsv1alpha1.ConditionTypePlacementPluginAttached, Status: metav1.ConditionFalse, Reason: workloadsv1alpha1.ReasonPluginResolutionFailed,
				})
				wc.Status.Conditions = append(wc.Status.Conditions, inFallbackTrue())
			},
			want: "",
		},
		{
			name: "plugin pending after a generation bump keeps a None latch",
			cs:   fallbackCS("100%"), reversion: &none,
			mutateWC: func(wc *workloadsv1alpha1.WorkloadClass) {
				setPluginPending(wc)
				wc.Status.Conditions = append(wc.Status.Conditions, inFallbackTrue())
			},
			pods: []client.Object{onDemandPod("pinned-od-1", "ondemand-node-1")},
			want: metav1.ConditionTrue,
		},
		{
			name: "stale placement conditions after a spec edit keep a None latch",
			cs:   fallbackCS("100%"), reversion: &none,
			mutateWC: func(wc *workloadsv1alpha1.WorkloadClass) {
				// The spec was edited (generation 2), but the controllers last observed generation 0.
				wc.Generation = 2
				wc.Status.Conditions = append(wc.Status.Conditions, inFallbackTrue())
			},
			pods: []client.Object{onDemandPod("pinned-od-1", "ondemand-node-1")},
			want: metav1.ConditionTrue,
		},
		{
			name: "plugin pending does not set the condition either",
			cs:   fallbackCS("100%"), reversion: &lazy,
			mutateWC: setPluginPending,
			pods:     []client.Object{spotTargetedPod("fallback-1", "ondemand-node-1")},
			want:     "",
		},
		{
			name: "Pods governed by an older overlapping WorkloadClass are not counted",
			cs:   fallbackCS("100%"), reversion: &lazy,
			pods: []client.Object{
				func() *workloadsv1alpha1.WorkloadClass {
					// Same {"app": "test"} selector as spot-wc, but created earlier, so it governs the Pods.
					older := newManagedWC(fallbackCS("100%"))
					older.Name = "older-wc"
					older.CreationTimestamp = metav1.NewTime(older.CreationTimestamp.Add(-time.Hour))
					return older
				}(),
				spotTargetedPod("fallback-1", "ondemand-node-1"),
			},
			want: metav1.ConditionFalse,
		},
		{
			name: "namespace-enforced WorkloadClass counts Pods outside its PodSelector",
			cs:   fallbackCS("100%"), reversion: &lazy,
			pods: []client.Object{
				&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
					Name: "default", Labels: map[string]string{"workloads.x-k8s.io/enforced-class": "spot-wc"},
				}},
				func() *corev1.Pod {
					// Not matched by spot-wc's {"app": "test"} selector, but it belongs to the namespace's enforced WorkloadClass.
					pod := spotTargetedPod("fallback-1", "ondemand-node-1")
					pod.Labels = map[string]string{"app": "other"}
					return pod
				}(),
			},
			want: metav1.ConditionTrue,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			wc := newManagedWC(tc.cs)
			if tc.mutateWC != nil {
				tc.mutateWC(wc)
			}
			objects := append([]client.Object{spotNodeObj.DeepCopy(), onDemandNodeObj.DeepCopy(), wc}, tc.pods...)
			if tc.reversion != nil {
				policy := newPolicy(*tc.reversion)
				policy.Spec.FallbackReservation = tc.reservation
				if tc.mutatePolicy != nil {
					tc.mutatePolicy(policy)
				}
				objects = append(objects, policy)
			}
			c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objects...).WithStatusSubresource(wc).Build()
			r := &GKESpotPlacementReconciler{Client: c, Scheme: scheme}

			if _, err := r.Reconcile(context.Background(), reconcile.Request{NamespacedName: client.ObjectKeyFromObject(wc)}); err != nil {
				t.Fatalf("Reconcile() unexpected error: %v", err)
			}
			if got := inFallbackStatus(t, c, wc); got != tc.want {
				t.Errorf("InFallback = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestReconcile_LatchedInFallbackKeepsObservedGenerationCurrent(t *testing.T) {
	scheme := newGKESpotScheme()
	wc := newManagedWC(fallbackCS("100%"))
	wc.Generation = 2
	for i := range wc.Status.Conditions {
		wc.Status.Conditions[i].ObservedGeneration = 2
	}
	latchedAt := metav1.NewTime(time.Now().Add(-time.Hour).Truncate(time.Second))
	latched := inFallbackTrue()
	latched.ObservedGeneration = 1
	latched.LastTransitionTime = latchedAt
	wc.Status.Conditions = append(wc.Status.Conditions, latched)

	c := fake.NewClientBuilder().WithScheme(scheme).
		WithObjects(spotNodeObj.DeepCopy(), onDemandNodeObj.DeepCopy(), wc, onDemandPod("pinned-od-1", "ondemand-node-1"),
			newPolicy(gkev1.SpotReversionPolicy{Action: gkev1.NoneReversionAction})).
		WithStatusSubresource(wc).Build()
	r := &GKESpotPlacementReconciler{Client: c, Scheme: scheme}
	if _, err := r.Reconcile(context.Background(), reconcile.Request{NamespacedName: client.ObjectKeyFromObject(wc)}); err != nil {
		t.Fatalf("Reconcile() unexpected error: %v", err)
	}

	latest := &workloadsv1alpha1.WorkloadClass{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(wc), latest); err != nil {
		t.Fatalf("failed to get WorkloadClass: %v", err)
	}
	cond := meta.FindStatusCondition(latest.Status.Conditions, workloadsv1alpha1.ConditionTypeInFallback)
	if cond == nil || cond.Status != metav1.ConditionTrue || cond.Reason != workloadsv1alpha1.ReasonFallbackActive {
		t.Fatalf("InFallback = %+v, want the latched True condition", cond)
	}
	if cond.ObservedGeneration != 2 {
		t.Errorf("InFallback ObservedGeneration = %d, want 2", cond.ObservedGeneration)
	}
	if !cond.LastTransitionTime.Equal(&latchedAt) {
		t.Errorf("InFallback LastTransitionTime = %v, want %v (preserved)", cond.LastTransitionTime, latchedAt)
	}
}

func TestSetFallbackCondition_OnlyTouchesInFallback(t *testing.T) {
	scheme := newGKESpotScheme()
	wc := newManagedWC(fallbackCS("100%"))
	wc.Status.MaintenanceReadiness = workloadsv1alpha1.ReadinessNotReady
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(wc).WithStatusSubresource(wc).Build()
	r := &GKESpotPlacementReconciler{Client: c, Scheme: scheme}

	cond := inFallbackTrue()
	if err := r.setFallbackCondition(context.Background(), wc, &cond); err != nil {
		t.Fatalf("setFallbackCondition() unexpected error: %v", err)
	}

	latest := &workloadsv1alpha1.WorkloadClass{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(wc), latest); err != nil {
		t.Fatalf("failed to get WorkloadClass: %v", err)
	}
	if latest.Status.MaintenanceReadiness != workloadsv1alpha1.ReadinessNotReady {
		t.Errorf("MaintenanceReadiness changed to %q", latest.Status.MaintenanceReadiness)
	}
	for _, ct := range []string{workloadsv1alpha1.ConditionTypePlacementValidated, workloadsv1alpha1.ConditionTypePlacementPluginAttached, workloadsv1alpha1.ConditionTypeInFallback} {
		if !meta.IsStatusConditionTrue(latest.Status.Conditions, ct) {
			t.Errorf("expected %s=True after update", ct)
		}
	}
	if !meta.IsStatusConditionTrue(wc.Status.Conditions, workloadsv1alpha1.ConditionTypeInFallback) {
		t.Errorf("expected the in-memory WorkloadClass to reflect the update")
	}
}

func TestPodFallbackStartTime(t *testing.T) {
	created := time.Date(2026, 9, 18, 10, 0, 0, 0, time.UTC)
	scheduled := created.Add(time.Minute)
	started := created.Add(2 * time.Minute)

	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{CreationTimestamp: metav1.NewTime(created)}}
	if got := podFallbackStartTime(pod); !got.Equal(created) {
		t.Errorf("with no status, got %v, want creation time %v", got, created)
	}
	pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodScheduled, Status: corev1.ConditionTrue, LastTransitionTime: metav1.NewTime(scheduled)}}
	if got := podFallbackStartTime(pod); !got.Equal(scheduled) {
		t.Errorf("with PodScheduled, got %v, want scheduled time %v", got, scheduled)
	}
	startTime := metav1.NewTime(started)
	pod.Status.StartTime = &startTime
	if got := podFallbackStartTime(pod); !got.Equal(started) {
		t.Errorf("with StartTime, got %v, want start time %v", got, started)
	}
}

func TestClassifyWorkloadPods_ClassifiesEachNodeFromASingleRead(t *testing.T) {
	scheme := newGKESpotScheme()
	wc := newManagedWC(fallbackCS("100%"))
	res := &gkev1.FallbackReservationPolicy{Name: "ml-a3-res"}
	resNode := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "res-node-1", Labels: map[string]string{
		utils.ReservationAffinityLabelKey: utils.ReservationAffinitySpecificValue,
		utils.ReservationNameLabelKey:     "ml-a3-res",
	}}}

	var nodeGets int
	c := fake.NewClientBuilder().WithScheme(scheme).
		WithObjects(spotNodeObj.DeepCopy(), onDemandNodeObj.DeepCopy(), resNode, wc,
			spotTargetedPod("spot-1", "spot-node-1"), spotTargetedPod("spot-2", "spot-node-1"),
			spotTargetedPod("reserved-1", "res-node-1"),
			spotTargetedPod("fallback-1", "ondemand-node-1"),
			spotTargetedPod("preempted-1", "deleted-spot-node"),
			spotTargetedPod("pending-1", "")).
		WithInterceptorFuncs(interceptor.Funcs{
			Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if _, ok := obj.(*corev1.Node); ok {
					nodeGets++
				}
				return cl.Get(ctx, key, obj, opts...)
			},
			List: func(ctx context.Context, cl client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
				if _, ok := list.(*corev1.NodeList); ok {
					t.Errorf("classifyWorkloadPods listed Nodes; want per-node reads")
				}
				return cl.List(ctx, list, opts...)
			},
		}).Build()
	r := &GKESpotPlacementReconciler{Client: c, Scheme: scheme}

	pods, err := r.classifyWorkloadPods(context.Background(), wc, res)
	if err != nil {
		t.Fatalf("classifyWorkloadPods() unexpected error: %v", err)
	}
	if pods.active != 6 || pods.spot != 2 || pods.pendingSpot != 2 || len(pods.fallback) != 1 || pods.fallback[0].Name != "fallback-1" {
		t.Errorf("classifyWorkloadPods() = active %d, spot %d, pendingSpot %d, fallback %v; want 6, 2, 2, [fallback-1]",
			pods.active, pods.spot, pods.pendingSpot, podNames(pods.fallback))
	}
	// One read per distinct node: spot-node-1, res-node-1, ondemand-node-1, deleted-spot-node.
	if nodeGets != 4 {
		t.Errorf("Node reads = %d, want 4 (each node read once)", nodeGets)
	}
}

func TestClassifyWorkloadPods_PropagatesNodeReadErrors(t *testing.T) {
	scheme := newGKESpotScheme()
	wc := newManagedWC(fallbackCS("100%"))
	c := fake.NewClientBuilder().WithScheme(scheme).
		WithObjects(onDemandNodeObj.DeepCopy(), wc, spotTargetedPod("fallback-1", "ondemand-node-1")).
		WithInterceptorFuncs(interceptor.Funcs{
			Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if _, ok := obj.(*corev1.Node); ok {
					return errors.New("cache unavailable")
				}
				return cl.Get(ctx, key, obj, opts...)
			},
		}).Build()
	r := &GKESpotPlacementReconciler{Client: c, Scheme: scheme}

	if _, err := r.classifyWorkloadPods(context.Background(), wc, nil); err == nil {
		t.Errorf("classifyWorkloadPods() error = nil, want the Node read error")
	}
}

func TestGKESpotPlacementPolicyPredicate(t *testing.T) {
	p := gkeSpotPlacementPolicyPredicate()
	base := newPolicy(gkev1.SpotReversionPolicy{Action: gkev1.NoneReversionAction})
	base.Generation = 1
	base.Status.Conditions[0].ObservedGeneration = 1

	edited := base.DeepCopy()
	edited.Generation = 2

	revalidated := edited.DeepCopy()
	revalidated.Status.Conditions[0].ObservedGeneration = 2

	invalidated := revalidated.DeepCopy()
	invalidated.Status.Conditions[0].Status = metav1.ConditionFalse

	unvalidated := base.DeepCopy()
	unvalidated.Status.Conditions = nil

	deleting := base.DeepCopy()
	now := metav1.Now()
	deleting.DeletionTimestamp = &now

	relabeled := base.DeepCopy()
	relabeled.Labels = map[string]string{"extra": "label"}

	testCases := []struct {
		name     string
		old, new *gkev1.GKESpotPlacementPolicy
		want     bool
	}{
		{name: "spec edit passes", old: base, new: edited, want: true},
		{name: "Validated observed for the new generation passes", old: edited, new: revalidated, want: true},
		{name: "Validated becoming False passes", old: revalidated, new: invalidated, want: true},
		{name: "Validated being set passes", old: unvalidated, new: base, want: true},
		{name: "deletion starting passes", old: base, new: deleting, want: true},
		{name: "metadata-only update is filtered", old: base, new: relabeled, want: false},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			if got := p.Update(event.UpdateEvent{ObjectOld: tc.old, ObjectNew: tc.new}); got != tc.want {
				t.Errorf("Update() = %v, want %v", got, tc.want)
			}
		})
	}
	if !p.Create(event.CreateEvent{Object: base}) || !p.Delete(event.DeleteEvent{Object: base}) {
		t.Errorf("expected create and delete events to pass")
	}
}

func podNames(pods []corev1.Pod) []string {
	names := make([]string, 0, len(pods))
	for i := range pods {
		names = append(names, pods[i].Name)
	}
	return names
}

func TestClassifyWorkloadPods_TerminatingFallbackRequiresAKnownOnDemandNode(t *testing.T) {
	scheme := newGKESpotScheme()
	wc := newManagedWC(fallbackCS("100%"))
	terminating := func(name, nodeName string) *corev1.Pod {
		pod := spotTargetedPod(name, nodeName)
		now := metav1.Now()
		pod.DeletionTimestamp = &now
		pod.Finalizers = []string{"test/keep"}
		return pod
	}
	c := fake.NewClientBuilder().WithScheme(scheme).
		WithObjects(spotNodeObj.DeepCopy(), onDemandNodeObj.DeepCopy(), wc,
			terminating("evicted-1", "ondemand-node-1"),
			terminating("preempted-1", "spot-node-1"),
			terminating("orphaned-1", "deleted-node")).
		Build()
	r := &GKESpotPlacementReconciler{Client: c, Scheme: scheme}

	pods, err := r.classifyWorkloadPods(context.Background(), wc, nil)
	if err != nil {
		t.Fatalf("classifyWorkloadPods() unexpected error: %v", err)
	}
	if pods.terminatingFallback != 1 {
		t.Errorf("terminatingFallback = %d, want 1 (only the Pod on the known On-Demand node)", pods.terminatingFallback)
	}
}
