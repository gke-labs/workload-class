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
	"strings"
	"testing"

	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	workloadsv1alpha1 "sigs.k8s.io/workload-class/api/v1alpha1"

	gkev1 "github.com/gke-labs/workload-class/api/v1"
)

func TestPolicyAttachment(t *testing.T) {
	for _, tc := range []struct {
		name                        string
		missing                     bool
		params                      string
		wantAttached, wantPlacement metav1.ConditionStatus
		wantMessage                 string
	}{
		{name: "no guardrails", wantAttached: metav1.ConditionTrue, wantPlacement: metav1.ConditionTrue},
		{name: "missing policy", missing: true, wantAttached: metav1.ConditionFalse, wantPlacement: metav1.ConditionFalse, wantMessage: "not found"},
		{name: "valid policy and strategy", params: `{"enforcementMode":"Required","minSpotRatio":"50%"}`, wantAttached: metav1.ConditionTrue, wantPlacement: metav1.ConditionTrue},
		{name: "policy disallowed", params: `{"enforcementMode":"Forbidden"}`, wantAttached: metav1.ConditionFalse, wantPlacement: metav1.ConditionFalse, wantMessage: "Forbidden"},
		{name: "invalid reversion", params: `{"reversion":{"requiredReversionAction":"Active"}}`, wantAttached: metav1.ConditionFalse, wantPlacement: metav1.ConditionFalse, wantMessage: "requiredReversionAction"},
		{name: "strategy violates minimum", params: `{"minSpotRatio":"80%"}`, wantAttached: metav1.ConditionTrue, wantPlacement: metav1.ConditionFalse, wantMessage: "minSpotRatio"},
		{name: "fallback disallowed", params: `{"fallback":{"allowFallbackToOnDemand":false}}`, wantAttached: metav1.ConditionTrue, wantPlacement: metav1.ConditionFalse, wantMessage: "fallback action"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			wc := newManagedWC(fallbackCS("50%"))
			wc.Generation = 4
			core := metav1.Condition{Type: workloadsv1alpha1.ConditionTypeValidated, Status: metav1.ConditionFalse, Reason: "Core", ObservedGeneration: 4}
			wc.Status.Conditions = []metav1.Condition{core}
			wc.Status.MaintenanceReadiness = workloadsv1alpha1.ReadinessUnknown
			foreign := wc.DeepCopy()
			foreign.Name = "other-plugin"
			foreign.Spec.InfrastructureProfileRef.Group = "another.example.org"
			policy := newPolicy(gkev1.SpotReversionPolicy{Action: gkev1.LazyReversionAction})
			policy.Generation = 2
			b := fake.NewClientBuilder().WithScheme(newGKESpotScheme()).WithStatusSubresource(wc, policy).WithObjects(wc, foreign)
			if !tc.missing {
				b.WithObjects(policy)
			}
			if tc.params != "" {
				g := maxFallbackGuardrail("guardrail", "1h")
				g.Spec.Constraints.Placement[0].Parameters = &apiextensionsv1.JSON{Raw: []byte(tc.params)}
				b.WithObjects(g)
			}
			c := b.Build()
			r := &GKESpotPlacementPolicyReconciler{Client: c, APIReader: c}
			req := reconcile.Request{NamespacedName: client.ObjectKeyFromObject(policy)}
			check := func() {
				t.Helper()
				if _, err := r.Reconcile(ctx, req); err != nil {
					t.Fatal(err)
				}
				if err := c.Get(ctx, client.ObjectKeyFromObject(wc), wc); err != nil {
					t.Fatal(err)
				}
			}
			check()
			attached := meta.FindStatusCondition(wc.Status.Conditions, workloadsv1alpha1.ConditionTypePlacementPluginAttached)
			placement := meta.FindStatusCondition(wc.Status.Conditions, workloadsv1alpha1.ConditionTypePlacementValidated)
			if attached == nil || attached.Status != tc.wantAttached || attached.ObservedGeneration != wc.Generation {
				t.Errorf("unexpected attachment: %+v", attached)
			}
			if placement == nil || placement.Status != tc.wantPlacement || placement.ObservedGeneration != wc.Generation || !strings.Contains(placement.Message, tc.wantMessage) {
				t.Errorf("unexpected placement: %+v", placement)
			}
			if wc.Status.MaintenanceReadiness != workloadsv1alpha1.ReadinessUnknown || wc.Status.Conditions[0] != core {
				t.Errorf("modified core status: %+v", wc.Status)
			}
			if err := c.Get(ctx, client.ObjectKeyFromObject(foreign), foreign); err != nil {
				t.Fatal(err)
			}
			if len(foreign.Status.Conditions) != 1 {
				t.Errorf("modified unrelated provider: %+v", foreign.Status)
			}
			if !tc.missing {
				if err := c.Get(ctx, req.NamespacedName, policy); err != nil {
					t.Fatal(err)
				}
				validated := meta.FindStatusCondition(policy.Status.Conditions, workloadsv1alpha1.ConditionTypeValidated)
				if validated == nil || validated.Status != tc.wantAttached || validated.ObservedGeneration != policy.Generation {
					t.Errorf("unexpected policy validation: %+v", validated)
				}
			}
			version := wc.ResourceVersion
			check()
			if wc.ResourceVersion != version {
				t.Errorf("second reconcile changed WorkloadClass")
			}
		})
	}
}

func TestRepairPlacementStatus(t *testing.T) {
	wc := newManagedWC(fallbackCS("50%"))
	after := wc.DeepCopy()
	meta.RemoveStatusCondition(&after.Status.Conditions, workloadsv1alpha1.ConditionTypePlacementValidated)
	if !placementStatusChanged(event.UpdateEvent{ObjectOld: wc, ObjectNew: after}) {
		t.Error("lost placement status must trigger reconciliation")
	}
	after = wc.DeepCopy()
	meta.RemoveStatusCondition(&after.Status.Conditions, workloadsv1alpha1.ConditionTypeValidated)
	if placementStatusChanged(event.UpdateEvent{ObjectOld: wc, ObjectNew: after}) {
		t.Error("core condition changes should not trigger policy attachment")
	}
}

func TestDetachAfterReferenceRemoved(t *testing.T) {
	wc := newManagedWC(fallbackCS("50%"))
	wc.Spec.InfrastructureProfileRef = nil
	wc.Generation = 2
	meta.SetStatusCondition(&wc.Status.Conditions, attachmentCondition(testPolicyName, nil))
	wc.Status.Conditions = append(wc.Status.Conditions, inFallbackTrue())
	c := fake.NewClientBuilder().WithScheme(newGKESpotScheme()).WithStatusSubresource(wc).WithObjects(wc).Build()
	r := &GKESpotPlacementReconciler{Client: c}
	req := reconcile.Request{NamespacedName: client.ObjectKeyFromObject(wc)}
	if _, err := r.Reconcile(t.Context(), req); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(t.Context(), req.NamespacedName, wc); err != nil {
		t.Fatal(err)
	}
	if len(wc.Status.Conditions) != 2 || !meta.IsStatusConditionTrue(wc.Status.Conditions, workloadsv1alpha1.ConditionTypeValidated) || !meta.IsStatusConditionTrue(wc.Status.Conditions, workloadsv1alpha1.ConditionTypeMaintenanceAllowed) {
		t.Errorf("unexpected status after detach: %+v", wc.Status)
	}
}
