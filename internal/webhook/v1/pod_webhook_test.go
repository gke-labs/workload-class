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
	"errors"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	gkev1 "github.com/gke-labs/workload-class/api/v1"
	"github.com/gke-labs/workload-class/internal/utils"
	workloadsv1alpha1 "sigs.k8s.io/workload-class/api/v1alpha1"
)

func newTestScheme() *runtime.Scheme {
	s := runtime.NewScheme()
	Expect(clientgoscheme.AddToScheme(s)).To(Succeed())
	Expect(workloadsv1alpha1.AddToScheme(s)).To(Succeed())
	Expect(gkev1.AddToScheme(s)).To(Succeed())
	return s
}

func newWorkloadClass(cs *workloadsv1alpha1.CapacityStrategy, conds []metav1.Condition) *workloadsv1alpha1.WorkloadClass {
	return &workloadsv1alpha1.WorkloadClass{
		ObjectMeta: metav1.ObjectMeta{Name: testWLCName, Namespace: testNamespace},
		Spec: workloadsv1alpha1.WorkloadClassSpec{
			PodSelector:      &metav1.LabelSelector{MatchLabels: map[string]string{"app": "batch"}},
			CapacityStrategy: cs,
			InfrastructureProfileRef: &workloadsv1alpha1.InfrastructureProfileReference{
				Group: gkev1.GroupVersion.Group,
				Kind:  gkev1.GKESpotPlacementPolicyKind,
				Name:  testPolicyName,
			},
		},
		Status: workloadsv1alpha1.WorkloadClassStatus{Conditions: conds},
	}
}

func newDefaulter(objs ...client.Object) *PodPlacementDefaulter {
	c := fake.NewClientBuilder().WithScheme(newTestScheme()).WithObjects(objs...).Build()
	return &PodPlacementDefaulter{Client: c}
}

func readyConditions() []metav1.Condition {
	return []metav1.Condition{
		{Type: workloadsv1alpha1.ConditionTypePlacementValidated, Status: metav1.ConditionTrue, Reason: workloadsv1alpha1.ReasonValidationPassed},
		{Type: workloadsv1alpha1.ConditionTypePlacementPluginAttached, Status: metav1.ConditionTrue, Reason: workloadsv1alpha1.ReasonProfileResolved},
	}
}

func expectUnmutated(pod *corev1.Pod) {
	ExpectWithOffset(1, pod.Spec.NodeSelector).To(BeEmpty())
	ExpectWithOffset(1, pod.Spec.Tolerations).To(BeEmpty())
	ExpectWithOffset(1, pod.Spec.Affinity).To(BeNil())
}

var _ = Describe("Pod Webhook", func() {
	var testCtx context.Context

	BeforeEach(func() {
		testCtx = context.Background()
	})

	Context("Checking placement readiness", func() {
		It("does nothing when no WorkloadClass matches", func() {
			pod := newIncomingPod()
			Expect(newDefaulter().Default(testCtx, pod)).To(Succeed())
			expectUnmutated(pod)
		})

		DescribeTable("leaves workloads not owned by this plugin unchanged",
			func(edit func(*workloadsv1alpha1.WorkloadClass)) {
				wc := newWorkloadClass(&workloadsv1alpha1.CapacityStrategy{}, readyConditions())
				edit(wc)
				policy := newSpotPolicy(gkev1.GKESpotPlacementPolicySpec{})
				pod := newIncomingPod()
				Expect(newDefaulter(wc, policy).Default(testCtx, pod)).To(Succeed())
				expectUnmutated(pod)
			},
			Entry("no profile", func(wc *workloadsv1alpha1.WorkloadClass) { wc.Spec.InfrastructureProfileRef = nil }),
			Entry("omitted group", func(wc *workloadsv1alpha1.WorkloadClass) { wc.Spec.InfrastructureProfileRef.Group = "" }),
			Entry("same kind in another group", func(wc *workloadsv1alpha1.WorkloadClass) {
				wc.Spec.InfrastructureProfileRef.Group = workloadsv1alpha1.GroupVersion.Group
			}),
			Entry("different kind", func(wc *workloadsv1alpha1.WorkloadClass) { wc.Spec.InfrastructureProfileRef.Kind = "OtherPolicy" }),
			Entry("no strategy", func(wc *workloadsv1alpha1.WorkloadClass) { wc.Spec.CapacityStrategy = nil }),
		)

		It("does nothing when PlacementValidated is False", func() {
			conds := readyConditions()
			conds[0].Status = metav1.ConditionFalse
			wlc := newWorkloadClass(&workloadsv1alpha1.CapacityStrategy{}, conds)
			pod := newIncomingPod()
			Expect(newDefaulter(wlc, newSpotPolicy(gkev1.GKESpotPlacementPolicySpec{})).Default(testCtx, pod)).To(Succeed())
			expectUnmutated(pod)
		})

		It("does nothing when PlacementPluginAttached is not set", func() {
			wlc := newWorkloadClass(&workloadsv1alpha1.CapacityStrategy{}, readyConditions()[:1])
			pod := newIncomingPod()
			Expect(newDefaulter(wlc, newSpotPolicy(gkev1.GKESpotPlacementPolicySpec{})).Default(testCtx, pod)).To(Succeed())
			expectUnmutated(pod)
		})

		It("does nothing when the conditions were observed for an older generation", func() {
			// The spec was edited (generation 3) but the controllers last reconciled generation 2.
			conds := readyConditions()
			for i := range conds {
				conds[i].ObservedGeneration = 2
			}
			wlc := newWorkloadClass(&workloadsv1alpha1.CapacityStrategy{}, conds)
			wlc.Generation = 3
			pod := newIncomingPod()
			Expect(newDefaulter(wlc, newSpotPolicy(gkev1.GKESpotPlacementPolicySpec{})).Default(testCtx, pod)).To(Succeed())
			expectUnmutated(pod)
		})

		It("mutates when the conditions were observed for the current generation", func() {
			conds := readyConditions()
			for i := range conds {
				conds[i].ObservedGeneration = 3
			}
			wlc := newWorkloadClass(&workloadsv1alpha1.CapacityStrategy{}, conds)
			wlc.Generation = 3
			pod := newIncomingPod()
			Expect(newDefaulter(wlc, newSpotPolicy(gkev1.GKESpotPlacementPolicySpec{})).Default(testCtx, pod)).To(Succeed())
			Expect(pod.Spec.NodeSelector).To(HaveKeyWithValue(SpotLabelKey, SpotLabelValue))
		})

		It("mutates when PlacementValidated is True even if Validated is False due to a disruption failure", func() {
			conds := []metav1.Condition{
				{Type: workloadsv1alpha1.ConditionTypeValidated, Status: metav1.ConditionFalse, Reason: workloadsv1alpha1.ReasonValidationFailed},
				{Type: workloadsv1alpha1.ConditionTypePlacementValidated, Status: metav1.ConditionTrue, Reason: workloadsv1alpha1.ReasonValidationPassed},
				{Type: workloadsv1alpha1.ConditionTypePlacementPluginAttached, Status: metav1.ConditionTrue, Reason: workloadsv1alpha1.ReasonProfileResolved},
			}
			wlc := newWorkloadClass(&workloadsv1alpha1.CapacityStrategy{}, conds)
			pod := newIncomingPod()
			Expect(newDefaulter(wlc, newSpotPolicy(gkev1.GKESpotPlacementPolicySpec{})).Default(testCtx, pod)).To(Succeed())
			Expect(pod.Spec.NodeSelector).To(HaveKeyWithValue(SpotLabelKey, SpotLabelValue))
		})

		It("fails open when the GKESpotPlacementPolicy does not exist", func() {
			wlc := newWorkloadClass(&workloadsv1alpha1.CapacityStrategy{}, readyConditions())
			pod := newIncomingPod()
			Expect(newDefaulter(wlc).Default(testCtx, pod)).To(Succeed())
			expectUnmutated(pod)
		})

		DescribeTable("does nothing when the GKESpotPlacementPolicy is not ready",
			func(edit func(p *gkev1.GKESpotPlacementPolicy)) {
				wlc := newWorkloadClass(&workloadsv1alpha1.CapacityStrategy{}, readyConditions())
				policy := newSpotPolicy(gkev1.GKESpotPlacementPolicySpec{})
				edit(policy)
				pod := newIncomingPod()
				Expect(newDefaulter(wlc, policy).Default(testCtx, pod)).To(Succeed())
				expectUnmutated(pod)
			},
			Entry("Validated is not set", func(p *gkev1.GKESpotPlacementPolicy) {
				p.Status.Conditions = nil
			}),
			Entry("Validated is False", func(p *gkev1.GKESpotPlacementPolicy) {
				p.Status.Conditions[0].Status = metav1.ConditionFalse
				p.Status.Conditions[0].Reason = workloadsv1alpha1.ReasonValidationFailed
			}),
			Entry("Validated was observed for an older generation", func(p *gkev1.GKESpotPlacementPolicy) {
				p.Generation = 3
				p.Status.Conditions[0].ObservedGeneration = 2
			}),
			Entry("the policy is being deleted", func(p *gkev1.GKESpotPlacementPolicy) {
				now := metav1.Now()
				p.DeletionTimestamp = &now
				p.Finalizers = []string{"test/keep"}
			}),
		)

		It("mutates when the GKESpotPlacementPolicy was validated for its current generation", func() {
			wlc := newWorkloadClass(&workloadsv1alpha1.CapacityStrategy{}, readyConditions())
			policy := newSpotPolicy(gkev1.GKESpotPlacementPolicySpec{})
			policy.Generation = 3
			policy.Status.Conditions[0].ObservedGeneration = 3
			pod := newIncomingPod()
			Expect(newDefaulter(wlc, policy).Default(testCtx, pod)).To(Succeed())
			Expect(pod.Spec.NodeSelector).To(HaveKeyWithValue(SpotLabelKey, SpotLabelValue))
		})
	})

	Context("When the WorkloadClass targets Spot", func() {
		It("does not write CapacityStrategy defaults back into the (cached) WorkloadClass", func() {
			wlc := newWorkloadClass(&workloadsv1alpha1.CapacityStrategy{}, readyConditions())
			pod := newIncomingPod()
			Expect(newDefaulter().mutatePodPlacement(testCtx, pod, wlc, newSpotPolicy(gkev1.GKESpotPlacementPolicySpec{}))).To(Succeed())

			Expect(pod.Spec.NodeSelector).To(HaveKeyWithValue(SpotLabelKey, SpotLabelValue))
			Expect(wlc.Spec.CapacityStrategy.Type).To(BeEmpty())
		})
		It("requires Spot when fallback action is Fail (defaults)", func() {
			wlc := newWorkloadClass(&workloadsv1alpha1.CapacityStrategy{}, readyConditions())
			pod := newIncomingPod()
			Expect(newDefaulter(wlc, newSpotPolicy(gkev1.GKESpotPlacementPolicySpec{})).Default(testCtx, pod)).To(Succeed())

			Expect(pod.Spec.NodeSelector).To(HaveKeyWithValue(SpotLabelKey, SpotLabelValue))
			Expect(pod.Spec.Tolerations).To(ContainElement(HaveField("Key", SpotLabelKey)))
		})

		It("prefers Spot and restricts fallback machine families when fallback is FallbackToOnDemand", func() {
			wlc := newWorkloadClass(&workloadsv1alpha1.CapacityStrategy{Action: workloadsv1alpha1.FallbackActionFallbackToOnDemand}, readyConditions())
			policy := newSpotPolicy(gkev1.GKESpotPlacementPolicySpec{FallbackAllowedMachineFamilies: []string{"e2", "n2d"}})
			pod := newIncomingPod()
			Expect(newDefaulter(wlc, policy).Default(testCtx, pod)).To(Succeed())

			Expect(pod.Spec.NodeSelector).NotTo(HaveKey(SpotLabelKey))
			Expect(utils.IsPodTargetedForSpot(pod)).To(BeTrue())
			Expect(pod.Spec.Affinity.NodeAffinity.PreferredDuringSchedulingIgnoredDuringExecution).To(HaveLen(1))
			Expect(requiredTerms(pod)).To(Equal([]corev1.NodeSelectorTerm{
				{MatchExpressions: []corev1.NodeSelectorRequirement{spotIn()}},
				{MatchExpressions: []corev1.NodeSelectorRequirement{
					spotDoesNotExist(),
					{Key: MachineFamilyLabelKey, Operator: corev1.NodeSelectorOpIn, Values: []string{"e2", "n2d"}},
				}},
			}))
		})

		It("targets the CustomComputeClass when set", func() {
			wlc := newWorkloadClass(&workloadsv1alpha1.CapacityStrategy{}, readyConditions())
			policy := newSpotPolicy(gkev1.GKESpotPlacementPolicySpec{CustomComputeClass: "spot-first"})
			pod := newIncomingPod()
			Expect(newDefaulter(wlc, policy).Default(testCtx, pod)).To(Succeed())

			Expect(pod.Spec.NodeSelector).To(HaveKeyWithValue(ComputeClassLabelKey, "spot-first"))
		})

		It("keeps Pods on On-Demand when reversion is None and the workload is in fallback", func() {
			wlc := newWorkloadClass(&workloadsv1alpha1.CapacityStrategy{Action: workloadsv1alpha1.FallbackActionFallbackToOnDemand}, readyConditions())
			policy := newSpotPolicy(gkev1.GKESpotPlacementPolicySpec{Reversion: gkev1.SpotReversionPolicy{Action: gkev1.NoneReversionAction}})
			// A Spot-targeted Pod running on an On-Demand node indicates fallback.
			existing := newExistingPod("batch-0", "od-node", true)
			pod := newIncomingPod()
			Expect(newDefaulter(wlc, policy, existing, newNode("od-node", false)).Default(testCtx, pod)).To(Succeed())

			expectOnDemand(pod)
		})

		It("targets Spot when reversion is Lazy even if the workload is in fallback", func() {
			wlc := newWorkloadClass(&workloadsv1alpha1.CapacityStrategy{Action: workloadsv1alpha1.FallbackActionFallbackToOnDemand}, readyConditions())
			policy := newSpotPolicy(gkev1.GKESpotPlacementPolicySpec{Reversion: gkev1.SpotReversionPolicy{Action: gkev1.LazyReversionAction}})
			existing := newExistingPod("batch-0", "od-node", true)
			pod := newIncomingPod()
			Expect(newDefaulter(wlc, policy, existing, newNode("od-node", false)).Default(testCtx, pod)).To(Succeed())

			Expect(utils.IsPodTargetedForSpot(pod)).To(BeTrue())
		})
	})

	Context("When the WorkloadClass has a SpotRatio below 100%", func() {
		It("places the Pod on Spot while below the target ratio", func() {
			wlc := newWorkloadClass(&workloadsv1alpha1.CapacityStrategy{SpotRatio: "50%"}, readyConditions())
			// 1 Spot of 2 existing -> 1/3 < 50%, so the next Pod goes to Spot.
			objs := []client.Object{
				wlc, newSpotPolicy(gkev1.GKESpotPlacementPolicySpec{}),
				newExistingPod("batch-0", "spot-node", true), newExistingPod("batch-1", "od-node", false),
				newNode("spot-node", true), newNode("od-node", false),
			}
			pod := newIncomingPod()
			Expect(newDefaulter(objs...).Default(testCtx, pod)).To(Succeed())

			Expect(utils.IsPodTargetedForSpot(pod)).To(BeTrue())
		})

		It("places the Pod on On-Demand once the target ratio is met", func() {
			wlc := newWorkloadClass(&workloadsv1alpha1.CapacityStrategy{SpotRatio: "50%"}, readyConditions())
			// 2 Spot of 3 existing -> 2/4 is not < 50%, so the next Pod goes to On-Demand.
			objs := []client.Object{
				wlc, newSpotPolicy(gkev1.GKESpotPlacementPolicySpec{}),
				newExistingPod("batch-0", "spot-node", true), newExistingPod("batch-1", "spot-node", true),
				newExistingPod("batch-2", "od-node", false),
				newNode("spot-node", true), newNode("od-node", false),
			}
			pod := newIncomingPod()
			Expect(newDefaulter(objs...).Default(testCtx, pod)).To(Succeed())

			expectOnDemand(pod)
		})

		It("places all Pods on On-Demand when SpotRatio is 0%", func() {
			wlc := newWorkloadClass(&workloadsv1alpha1.CapacityStrategy{SpotRatio: "0%"}, readyConditions())
			pod := newIncomingPod()
			Expect(newDefaulter(wlc, newSpotPolicy(gkev1.GKESpotPlacementPolicySpec{})).Default(testCtx, pod)).To(Succeed())

			expectOnDemand(pod)
		})
	})

	Context("When the WorkloadClass targets OnDemand", func() {
		It("pins the Pod to On-Demand and strips Spot targeting without inheriting policy CustomComputeClass", func() {
			wlc := newWorkloadClass(&workloadsv1alpha1.CapacityStrategy{Type: workloadsv1alpha1.SpotPlacementTypeOnDemand}, readyConditions())
			pod := newIncomingPod()
			setNodeSelector(pod, SpotLabelKey, SpotLabelValue)
			ensureSpotToleration(pod)
			Expect(newDefaulter(wlc, newSpotPolicy(gkev1.GKESpotPlacementPolicySpec{CustomComputeClass: "spot-first"})).Default(testCtx, pod)).To(Succeed())

			expectOnDemand(pod)
			Expect(pod.Spec.NodeSelector).NotTo(HaveKey(ComputeClassLabelKey))
		})

		It("does not inherit policy CustomComputeClass on spotRatio=0 or Reversion=None fallback stickiness", func() {
			policy := newSpotPolicy(gkev1.GKESpotPlacementPolicySpec{CustomComputeClass: "spot-first"})

			ratioZeroPod := newIncomingPod()
			ratioZeroWC := newWorkloadClass(&workloadsv1alpha1.CapacityStrategy{Type: workloadsv1alpha1.SpotPlacementTypeSpot, SpotRatio: "0%"}, readyConditions())
			Expect(newDefaulter(ratioZeroWC, policy).Default(testCtx, ratioZeroPod)).To(Succeed())
			expectOnDemand(ratioZeroPod)
			Expect(ratioZeroPod.Spec.NodeSelector).NotTo(HaveKey(ComputeClassLabelKey))

			inFallback := append(readyConditions(), metav1.Condition{
				Type: workloadsv1alpha1.ConditionTypeInFallback, Status: metav1.ConditionTrue, Reason: workloadsv1alpha1.ReasonFallbackActive,
			})
			stickyPod := newIncomingPod()
			stickyWC := newWorkloadClass(&workloadsv1alpha1.CapacityStrategy{
				Type:   workloadsv1alpha1.SpotPlacementTypeSpot,
				Action: workloadsv1alpha1.FallbackActionFallbackToOnDemand,
			}, inFallback)
			Expect(newDefaulter(stickyWC, policy).Default(testCtx, stickyPod)).To(Succeed())
			expectOnDemand(stickyPod)
			Expect(stickyPod.Spec.NodeSelector).NotTo(HaveKey(ComputeClassLabelKey))
		})

		DescribeTable("admits the Pod unmodified when existing Pods cannot be listed",
			func(cs *workloadsv1alpha1.CapacityStrategy, reversion gkev1.ReversionAction) {
				wlc := newWorkloadClass(cs, readyConditions())
				policy := newSpotPolicy(gkev1.GKESpotPlacementPolicySpec{
					Reversion: gkev1.SpotReversionPolicy{Action: reversion},
				})
				c := fake.NewClientBuilder().WithScheme(newTestScheme()).WithObjects(wlc, policy).
					WithInterceptorFuncs(interceptor.Funcs{List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
						if _, ok := list.(*corev1.PodList); ok {
							return errors.New("list failed")
						}
						return c.List(ctx, list, opts...)
					}}).Build()
				pod := newIncomingPod()
				Expect((&PodPlacementDefaulter{Client: c}).Default(testCtx, pod)).To(Succeed())
				expectUnmutated(pod)
			},
			Entry("spotRatio below 100%", &workloadsv1alpha1.CapacityStrategy{SpotRatio: "50%"}, gkev1.LazyReversionAction),
			Entry("Reversion None fallback stickiness",
				&workloadsv1alpha1.CapacityStrategy{Action: workloadsv1alpha1.FallbackActionFallbackToOnDemand}, gkev1.NoneReversionAction),
		)
	})
})
