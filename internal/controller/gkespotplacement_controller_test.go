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
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	workloadsv1alpha1 "sigs.k8s.io/workload-class/api/v1alpha1"

	gkev1 "github.com/gke-labs/workload-class/api/v1"
)

const testPolicyName = "spot-policy"

func newGKESpotScheme() *runtime.Scheme {
	scheme := runtime.NewScheme()
	utilruntime.Must(corev1.AddToScheme(scheme))
	utilruntime.Must(gkev1.AddToScheme(scheme))
	utilruntime.Must(workloadsv1alpha1.AddToScheme(scheme))
	return scheme
}

func gkePolicyRef() *workloadsv1alpha1.InfrastructureProfileReference {
	return &workloadsv1alpha1.InfrastructureProfileReference{
		Group: gkev1.GroupVersion.Group,
		Kind:  gkev1.GKESpotPlacementPolicyKind,
		Name:  "spot-policy",
	}
}

func trueCondition(condType string) metav1.Condition {
	return metav1.Condition{Type: condType, Status: metav1.ConditionTrue, Reason: "Test"}
}

// gkeSpotWC returns a WorkloadClass with a default (Spot) CapacityStrategy, the given profile ref, and conditions.
func gkeSpotWC(ref *workloadsv1alpha1.InfrastructureProfileReference, conds ...metav1.Condition) *workloadsv1alpha1.WorkloadClass {
	wc := makeWC("spot-wc", metav1.Now())
	wc.Spec.CapacityStrategy = &workloadsv1alpha1.CapacityStrategy{}
	wc.Spec.InfrastructureProfileRef = ref
	wc.Status.Conditions = conds
	return wc
}

func TestGKESpotPlacementReconciler_Reconcile(t *testing.T) {
	scheme := newGKESpotScheme()

	testCases := []struct {
		name string
		wc   *workloadsv1alpha1.WorkloadClass
	}{
		{name: "missing WorkloadClass", wc: nil},
		{name: "not GKE Spot managed (other profile kind)", wc: gkeSpotWC(&workloadsv1alpha1.InfrastructureProfileReference{Kind: "KarpenterSpotPolicy", Name: "k"})},
		{name: "not validated", wc: gkeSpotWC(gkePolicyRef(), trueCondition(workloadsv1alpha1.ConditionTypePlacementPluginAttached))},
		{name: "validated but policy not attached", wc: gkeSpotWC(gkePolicyRef(), trueCondition(workloadsv1alpha1.ConditionTypePlacementValidated))},
		{name: "validated and attached", wc: gkeSpotWC(gkePolicyRef(), trueCondition(workloadsv1alpha1.ConditionTypePlacementValidated), trueCondition(workloadsv1alpha1.ConditionTypePlacementPluginAttached))},
		{name: "validated without a profile ref", wc: gkeSpotWC(nil, trueCondition(workloadsv1alpha1.ConditionTypePlacementValidated))},
	}

	if !isReady(gkeSpotWC(gkePolicyRef(), trueCondition(workloadsv1alpha1.ConditionTypePlacementPluginAttached),
		metav1.Condition{Type: workloadsv1alpha1.ConditionTypeValidated, Status: metav1.ConditionFalse, Reason: workloadsv1alpha1.ReasonValidationFailed},
		trueCondition(workloadsv1alpha1.ConditionTypePlacementValidated),
	)) {
		t.Errorf("isReady() = false when PlacementValidated=True and Validated=False, want true")
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			var objs []client.Object
			if tc.wc != nil {
				objs = append(objs, tc.wc)
			}
			r := &GKESpotPlacementReconciler{
				Client: fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).Build(),
				Scheme: scheme,
			}

			// None of these WorkloadClasses has Pods or a policy to act on, so every path completes without error or requeue.
			res, err := r.Reconcile(context.Background(), reconcile.Request{
				NamespacedName: client.ObjectKey{Name: "spot-wc", Namespace: "default"},
			})
			if err != nil {
				t.Fatalf("Reconcile() unexpected error: %v", err)
			}
			if res.RequeueAfter != 0 {
				t.Errorf("Reconcile() RequeueAfter = %v, want 0", res.RequeueAfter)
			}
		})
	}
}

func TestGKESpotManagedPredicate(t *testing.T) {
	p := gkeSpotManagedPredicate()
	managed := gkeSpotWC(gkePolicyRef())
	noRef := gkeSpotWC(nil)
	other := gkeSpotWC(&workloadsv1alpha1.InfrastructureProfileReference{Kind: "KarpenterSpotPolicy", Name: "k"})
	noStrategy := makeWC("plain", metav1.Now())

	if !p.Create(event.CreateEvent{Object: managed}) || p.Create(event.CreateEvent{Object: noRef}) {
		t.Errorf("expected create of GKE-managed WorkloadClasses to pass")
	}
	if p.Create(event.CreateEvent{Object: other}) || p.Create(event.CreateEvent{Object: noStrategy}) {
		t.Errorf("expected create of unmanaged WorkloadClasses to be filtered")
	}

	updateCases := []struct {
		name     string
		old, new client.Object
		want     bool
	}{
		{name: "managed to unmanaged (removes reference)", old: managed, new: noRef, want: true},
		{name: "managed to unmanaged (becomes other plugin)", old: managed, new: other, want: true},
		{name: "unmanaged to managed", old: other, new: managed, want: true},
		{name: "unmanaged to unmanaged", old: other, new: noStrategy, want: false},
	}
	for _, tc := range updateCases {
		if got := p.Update(event.UpdateEvent{ObjectOld: tc.old, ObjectNew: tc.new}); got != tc.want {
			t.Errorf("%s: Update() = %v, want %v", tc.name, got, tc.want)
		}
	}

	if p.Delete(event.DeleteEvent{Object: managed}) || p.Delete(event.DeleteEvent{Object: other}) {
		t.Errorf("expected delete events to be filtered")
	}
}

// makeWC returns a Ready WorkloadClass in the default namespace that selects app=test Pods.
func makeWC(name string, creationTime metav1.Time) *workloadsv1alpha1.WorkloadClass {
	return &workloadsv1alpha1.WorkloadClass{
		ObjectMeta: metav1.ObjectMeta{
			Name:              name,
			Namespace:         "default",
			UID:               types.UID("uid-" + name),
			CreationTimestamp: creationTime,
		},
		Spec: workloadsv1alpha1.WorkloadClassSpec{
			PodSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "test"}},
		},
		Status: workloadsv1alpha1.WorkloadClassStatus{
			MaintenanceReadiness: workloadsv1alpha1.ReadinessReady,
		},
	}
}

// newWorkloadPod returns a running Pod selected by makeWC, owned by a ReplicaSet, scheduled on nodeName
// (unscheduled if empty) and started at startTime.
func newWorkloadPod(name, nodeName string, startTime time.Time) *corev1.Pod {
	t := metav1.NewTime(startTime)
	isController := true
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              name,
			Namespace:         "default",
			Labels:            map[string]string{"app": "test"},
			CreationTimestamp: t,
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "apps/v1", Kind: "ReplicaSet", Name: "test-rs", UID: "rs-uid", Controller: &isController,
			}},
		},
		Spec:   corev1.PodSpec{NodeName: nodeName},
		Status: corev1.PodStatus{Phase: corev1.PodRunning, StartTime: &t},
	}
}

// onDemandPod returns a Pod without Spot targeting (placed on On-Demand on purpose), scheduled on nodeName.
func onDemandPod(name, nodeName string) *corev1.Pod {
	return newWorkloadPod(name, nodeName, time.Now().Add(-time.Hour))
}

// fallbackCS returns a Spot CapacityStrategy with the given ratio that allows falling back to On-Demand.
func fallbackCS(ratio string) *workloadsv1alpha1.CapacityStrategy {
	return &workloadsv1alpha1.CapacityStrategy{SpotRatio: ratio, Action: workloadsv1alpha1.FallbackActionFallbackToOnDemand}
}

// newManagedWC returns a validated WorkloadClass with the given CapacityStrategy that references testPolicyName
// and has the policy attached.
func newManagedWC(cs *workloadsv1alpha1.CapacityStrategy) *workloadsv1alpha1.WorkloadClass {
	wc := makeWC("spot-wc", metav1.NewTime(time.Now().Add(-2*time.Hour)))
	wc.Spec.CapacityStrategy = cs
	wc.Spec.InfrastructureProfileRef = gkePolicyRef()
	wc.Status.Conditions = []metav1.Condition{
		trueCondition(workloadsv1alpha1.ConditionTypeMaintenanceAllowed),
		{Type: workloadsv1alpha1.ConditionTypeValidated, Status: metav1.ConditionTrue, Reason: workloadsv1alpha1.ReasonValidationPassed},
		{Type: workloadsv1alpha1.ConditionTypePlacementValidated, Status: metav1.ConditionTrue, Reason: workloadsv1alpha1.ReasonValidationPassed},
		{Type: workloadsv1alpha1.ConditionTypePlacementPluginAttached, Status: metav1.ConditionTrue, Reason: workloadsv1alpha1.ReasonProfileResolved},
	}
	return wc
}

// newPolicy returns a GKESpotPlacementPolicy with the given reversion that the policy controller has validated.
func newPolicy(reversion gkev1.SpotReversionPolicy) *gkev1.GKESpotPlacementPolicy {
	return &gkev1.GKESpotPlacementPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: testPolicyName},
		Spec:       gkev1.GKESpotPlacementPolicySpec{Reversion: reversion},
		Status: gkev1.GKESpotPlacementPolicyStatus{
			Conditions: []metav1.Condition{
				{Type: workloadsv1alpha1.ConditionTypeValidated, Status: metav1.ConditionTrue, Reason: workloadsv1alpha1.ReasonValidationPassed},
			},
		},
	}
}
func TestPodPlacementChangePredicate(t *testing.T) {
	p := podPlacementChangePredicate()
	pending := onDemandPod("pending", "")
	bound := onDemandPod("bound", "node-1")
	terminating := bound.DeepCopy()
	now := metav1.Now()
	terminating.DeletionTimestamp = &now
	succeeded := bound.DeepCopy()
	succeeded.Status.Phase = corev1.PodSucceeded
	relabeled := bound.DeepCopy()
	relabeled.Labels["extra"] = "label"

	if p.Create(event.CreateEvent{Object: pending}) {
		t.Errorf("expected create of an unscheduled Pod to be filtered")
	}
	if !p.Create(event.CreateEvent{Object: bound}) {
		t.Errorf("expected create of a scheduled Pod to pass")
	}
	updateCases := []struct {
		name     string
		old, new *corev1.Pod
		want     bool
	}{
		{name: "binding to a node passes", old: pending, new: bound, want: true},
		{name: "starting to terminate passes", old: bound, new: terminating, want: true},
		{name: "reaching a terminal phase passes", old: bound, new: succeeded, want: true},
		{name: "unrelated update is filtered", old: bound, new: relabeled, want: false},
	}
	for _, tc := range updateCases {
		if got := p.Update(event.UpdateEvent{ObjectOld: tc.old, ObjectNew: tc.new}); got != tc.want {
			t.Errorf("%s: Update() = %v, want %v", tc.name, got, tc.want)
		}
	}
	if !p.Delete(event.DeleteEvent{Object: bound}) {
		t.Errorf("expected delete to pass")
	}
}
func TestFindWorkloadClassForPod(t *testing.T) {
	scheme := newGKESpotScheme()
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "default"}}
	pod := onDemandPod("p", "node-1")

	testCases := []struct {
		name string
		wc   *workloadsv1alpha1.WorkloadClass
		pod  *corev1.Pod
		want int
	}{
		{name: "tracked WorkloadClass is enqueued", wc: newManagedWC(fallbackCS("100%")), pod: pod, want: 1},
		{name: "FallbackAction Fail is not enqueued", wc: newManagedWC(&workloadsv1alpha1.CapacityStrategy{Action: workloadsv1alpha1.FallbackActionFail}), pod: pod, want: 0},
		{name: "other plugin's WorkloadClass is not enqueued", wc: func() *workloadsv1alpha1.WorkloadClass {
			wc := newManagedWC(fallbackCS("100%"))
			wc.Spec.InfrastructureProfileRef = &workloadsv1alpha1.InfrastructureProfileReference{Kind: "KarpenterSpotPolicy", Name: "k"}
			return wc
		}(), pod: pod, want: 0},
		{name: "Pod matching no WorkloadClass is not enqueued", wc: newManagedWC(fallbackCS("100%")), pod: func() *corev1.Pod {
			p := onDemandPod("p", "node-1")
			p.Labels = map[string]string{"app": "other"}
			return p
		}(), want: 0},
		{name: "namespace without WorkloadClasses is skipped", wc: nil, pod: pod, want: 0},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			objs := []client.Object{ns}
			if tc.wc != nil {
				objs = append(objs, tc.wc)
			}
			r := &GKESpotPlacementReconciler{Client: fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).Build(), Scheme: scheme}
			if got := len(r.findWorkloadClassForPod(context.Background(), tc.pod)); got != tc.want {
				t.Errorf("findWorkloadClassForPod() returned %d requests, want %d", got, tc.want)
			}
		})
	}
}
func TestFindWorkloadClassesForPolicy(t *testing.T) {
	scheme := newGKESpotScheme()

	matchingWC := newManagedWC(fallbackCS("100%"))
	failWC := newManagedWC(&workloadsv1alpha1.CapacityStrategy{Action: workloadsv1alpha1.FallbackActionFail})
	failWC.Name = "fail-wc"
	otherPolicyWC := newManagedWC(fallbackCS("100%"))
	otherPolicyWC.Name = "other-policy-wc"
	otherPolicyWC.Spec.InfrastructureProfileRef = &workloadsv1alpha1.InfrastructureProfileReference{Kind: "GKESpotPlacementPolicy", Name: "other-policy"}
	noRefWC := newManagedWC(fallbackCS("80%"))
	noRefWC.Name = "no-ref-wc"
	noRefWC.Spec.InfrastructureProfileRef = nil

	r := &GKESpotPlacementReconciler{
		Client: fake.NewClientBuilder().WithScheme(scheme).WithObjects(matchingWC, failWC, otherPolicyWC, noRefWC).Build(),
		Scheme: scheme,
	}

	policy := newPolicy(gkev1.SpotReversionPolicy{Action: gkev1.ActiveReversionAction})
	reqs := r.findWorkloadClassesForPolicy(context.Background(), policy)
	if len(reqs) != 1 || reqs[0].Name != matchingWC.Name || reqs[0].Namespace != matchingWC.Namespace {
		t.Errorf("expected a single reconcile request for %s/%s, got %v", matchingWC.Namespace, matchingWC.Name, reqs)
	}

	if reqs := r.findWorkloadClassesForPolicy(context.Background(), &gkev1.GKESpotPlacementPolicy{ObjectMeta: metav1.ObjectMeta{Name: "unused"}}); len(reqs) != 0 {
		t.Errorf("expected 0 reconcile requests for unused policy, got %d", len(reqs))
	}
	if reqs := r.findWorkloadClassesForPolicy(context.Background(), nil); len(reqs) != 0 {
		t.Errorf("expected 0 reconcile requests for nil object, got %d", len(reqs))
	}
}

func TestIsReadyAndStalePlacementConditions(t *testing.T) {
	atGen := func(c metav1.Condition, gen int64) metav1.Condition {
		c.ObservedGeneration = gen
		return c
	}
	validated := trueCondition(workloadsv1alpha1.ConditionTypePlacementValidated)
	attached := trueCondition(workloadsv1alpha1.ConditionTypePlacementPluginAttached)

	testCases := []struct {
		name      string
		ref       *workloadsv1alpha1.InfrastructureProfileReference
		conds     []metav1.Condition
		wantReady bool
		wantStale bool
	}{
		{
			name:      "current_generation_with_policy",
			ref:       gkePolicyRef(),
			conds:     []metav1.Condition{atGen(validated, 3), atGen(attached, 3)},
			wantReady: true,
		},
		{
			name:      "stale_PlacementValidated",
			ref:       gkePolicyRef(),
			conds:     []metav1.Condition{atGen(validated, 2), atGen(attached, 3)},
			wantStale: true,
		},
		{
			name:      "stale_PlacementPluginAttached",
			ref:       gkePolicyRef(),
			conds:     []metav1.Condition{atGen(validated, 3), atGen(attached, 2)},
			wantStale: true,
		},
		{
			name:  "without_a_policy_ref_is_never_ready",
			conds: []metav1.Condition{atGen(validated, 3), atGen(attached, 2)},
		},
		{
			name:  "missing_PlacementValidated_is_not_stale",
			ref:   gkePolicyRef(),
			conds: []metav1.Condition{atGen(attached, 3)},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			wc := gkeSpotWC(tc.ref, tc.conds...)
			wc.Generation = 3
			if got := isReady(wc); got != tc.wantReady {
				t.Errorf("isReady() = %v, want %v", got, tc.wantReady)
			}
			if got := hasStalePlacementConditions(wc); got != tc.wantStale {
				t.Errorf("hasStalePlacementConditions() = %v, want %v", got, tc.wantStale)
			}
		})
	}
}
