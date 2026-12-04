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
	"reflect"
	"strings"
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/tools/events"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	workloadsv1 "github.com/gke-labs/workload-class/api/v1"
	"github.com/gke-labs/workload-class/internal/utils"
)

type GracePeriodSeconds int64

func (s GracePeriodSeconds) ApplyToDelete(opts *client.DeleteOptions) {
	secs := int64(s)
	opts.GracePeriodSeconds = &secs
}

var _ = Describe("WorkloadClass Controller", func() {
	Context("When reconciling a resource", func() {
		ctx := context.Background()
		const (
			workloadClassName = "test-resource"
			guardrailName     = "test-guardrail"
			podName           = "silly-goose-pod"
			defaultNamespace  = "default"
		)

		podLabels := map[string]string{
			"duck-duck": "goose", // Match the WC PodSelector
		}

		typeNamespacedName := types.NamespacedName{
			Name:      workloadClassName,
			Namespace: defaultNamespace,
		}
		typeNamespacedNamePod := types.NamespacedName{
			Name:      podName,
			Namespace: defaultNamespace,
		}
		typeNamespacedNameGuardrail := types.NamespacedName{
			Name:      guardrailName,
			Namespace: "", // Explicitly empty for cluster-scoped
		}
		var (
			controllerReconciler *WorkloadClassReconciler
			fakeRecorder         *events.FakeRecorder
		)

		// restrictGuardrailDays limits the guardrail to Sunday-Tuesday. It is not part of the default guardrail,
		// because a WorkloadClass that omits allowedDisruptionWindows allows disruption on every day and would
		// then fail validation.
		restrictGuardrailDays := func() {
			GinkgoHelper()
			guardrail := &workloadsv1.WorkloadClassGuardrail{}
			Expect(k8sClient.Get(ctx, typeNamespacedNameGuardrail, guardrail)).To(Succeed())
			guardrail.Spec.Constraints.Disruption.DaysOfWeek = []string{"Sunday", "Monday", "Tuesday"}
			Expect(k8sClient.Update(ctx, guardrail)).To(Succeed())
		}

		BeforeEach(func() {
			fakeRecorder = events.NewFakeRecorder(100)
			controllerReconciler = &WorkloadClassReconciler{
				Client:   k8sClient,
				Scheme:   k8sClient.Scheme(),
				Recorder: fakeRecorder,
			}

			By("Creating the custom resource for the Kind WorkloadClass")
			workloadclass := &workloadsv1.WorkloadClass{}
			err := k8sClient.Get(ctx, typeNamespacedName, workloadclass)
			if err != nil && errors.IsNotFound(err) {
				resource := &workloadsv1.WorkloadClass{
					ObjectMeta: metav1.ObjectMeta{
						Name:      workloadClassName,
						Namespace: defaultNamespace,
					},
					Spec: workloadsv1.WorkloadClassSpec{
						DisruptionPolicy: workloadsv1.DisruptionPolicy{
							MaxNonDisruptionDurationDays: 1,
						},
					},
				}
				Expect(k8sClient.Create(ctx, resource)).To(Succeed())
			}

			By("Creating the custom resource for the Kind WorkloadClassGuardrail")
			guardrail := &workloadsv1.WorkloadClassGuardrail{
				ObjectMeta: metav1.ObjectMeta{
					Name: guardrailName,
				},
				Spec: workloadsv1.WorkloadClassGuardrailSpec{
					Constraints: workloadsv1.Constraints{
						Disruption: workloadsv1.Disruption{
							MaxAllowedWindows:            int32(2),
							MaxNonDisruptionDurationDays: 3,
						},
					},
				},
			}
			Expect(k8sClient.Create(ctx, guardrail)).To(Succeed())

			By("Creating a Pod")
			pod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      podName,
					Namespace: defaultNamespace,
					Labels:    podLabels,
				},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{
						{
							Name:  "duckling",
							Image: "nginx:latest",
						},
					},
				},
			}
			Expect(k8sClient.Create(ctx, pod)).To(Succeed())
		})

		AfterEach(func() {
			By("Cleanup the specific resource instance WorkloadClass")
			resource := &workloadsv1.WorkloadClass{}
			Expect(k8sClient.Get(ctx, typeNamespacedName, resource)).To(Succeed())
			Expect(k8sClient.Delete(ctx, resource)).To(Succeed())

			By("Cleanup pod")
			pod := &corev1.Pod{}
			Expect(k8sClient.Get(ctx, typeNamespacedNamePod, pod)).To(Succeed())
			Expect(k8sClient.Delete(ctx, pod)).To(Succeed())

			By("Cleanup guardrail to be recreated for the next test")
			gr := &workloadsv1.WorkloadClassGuardrail{}
			Expect(k8sClient.Get(ctx, typeNamespacedNameGuardrail, gr)).To(Succeed())
			Expect(k8sClient.Delete(ctx, gr)).To(Succeed())

			By("Cleanup PDB")
			// envtest does not run the garbage collector, so owned PDBs must be deleted explicitly.
			pdbKey := types.NamespacedName{
				Name:      utils.PDBName(podName),
				Namespace: defaultNamespace,
			}
			pdb := &policyv1.PodDisruptionBudget{}
			if err := k8sClient.Get(ctx, pdbKey, pdb); err == nil {
				_ = k8sClient.Delete(ctx, pdb)
			}
		})

		It("should successfully reconcile the resource", func() {
			By("Reconciling the created resource")
			_, err := controllerReconciler.Reconcile(ctx, reconcile.Request{
				NamespacedName: typeNamespacedName,
			})
			Expect(err).NotTo(HaveOccurred())
		})
		// Validate against guardrails
		It("should fail validation if number of DisruptionWindows less than or equal to MaxAllowedWindows", func() {
			By("updating WorkloadClass with 3 windows")
			wc := &workloadsv1.WorkloadClass{}
			Expect(k8sClient.Get(ctx, typeNamespacedName, wc)).To(Succeed())
			wc.Spec.DisruptionPolicy.AllowedDisruptionWindows = []workloadsv1.DisruptionWindow{
				{Name: "M", DaysOfWeek: []string{"Monday"}, StartTime: "10:00", EndTime: "12:00"},
				{Name: "MT", DaysOfWeek: []string{"Monday", "Tuesday"}, StartTime: "10:00", EndTime: "12:00"},
				{Name: "T", DaysOfWeek: []string{"Tuesday"}, StartTime: "10:00", EndTime: "12:00"},
			}
			Expect(k8sClient.Update(ctx, wc)).To(Succeed())

			By("Reconciling")
			_, err := controllerReconciler.Reconcile(ctx, reconcile.Request{
				NamespacedName: typeNamespacedName,
			})
			Expect(err).NotTo(HaveOccurred())

			By("Checking Status")
			updatedWC := &workloadsv1.WorkloadClass{}
			Eventually(func() bool {
				err := k8sClient.Get(ctx, typeNamespacedName, updatedWC)
				if err != nil {
					return false
				}
				for _, cond := range updatedWC.Status.Conditions {
					if cond.Type == workloadsv1.ConditionTypeValidated {
						return cond.Status == metav1.ConditionFalse &&
							cond.Reason == workloadsv1.ReasonValidationFailed &&
							strings.Contains(cond.Message, "`allowedDisruptionWindows` must have at most 2 items (guardrail limit), got 3")
					}
				}
				return false
			}, "10s", "1s").Should(BeTrue())
		})

		It("should fail if the window DaysOfWeek is not a subset of the guardrail DaysOfWeek", func() {
			restrictGuardrailDays()

			By("updating WorkloadClass with DisruptionWindow outside of DaysOfWeek")
			wc := &workloadsv1.WorkloadClass{}
			Expect(k8sClient.Get(ctx, typeNamespacedName, wc)).To(Succeed())
			wc.Spec.DisruptionPolicy.AllowedDisruptionWindows = []workloadsv1.DisruptionWindow{
				{Name: "M", DaysOfWeek: []string{"Friday"}, StartTime: "10:00", EndTime: "12:00"},
			}
			Expect(k8sClient.Update(ctx, wc)).To(Succeed())

			By("Reconciling")
			_, err := controllerReconciler.Reconcile(ctx, reconcile.Request{
				NamespacedName: typeNamespacedName,
			})
			Expect(err).NotTo(HaveOccurred())

			By("Checking Status")
			updatedWC := &workloadsv1.WorkloadClass{}
			Eventually(func() bool {
				err := k8sClient.Get(ctx, typeNamespacedName, updatedWC)
				if err != nil {
					return false
				}
				for _, cond := range updatedWC.Status.Conditions {
					if cond.Type == workloadsv1.ConditionTypeValidated {
						return cond.Status == metav1.ConditionFalse &&
							cond.Reason == workloadsv1.ReasonValidationFailed &&
							strings.Contains(cond.Message, "must contain only 'Sunday', 'Monday', 'Tuesday' (guardrail limit)")
					}
				}
				return false
			}, "10s", "1s").Should(BeTrue())
		})

		It("should fail if timeZone is invalid", func() {
			By("updating WorkloadClass with DisruptionWindow outside of DaysOfWeek")
			wc := &workloadsv1.WorkloadClass{}
			Expect(k8sClient.Get(ctx, typeNamespacedName, wc)).To(Succeed())
			wc.Spec.DisruptionPolicy.AllowedDisruptionWindows = []workloadsv1.DisruptionWindow{
				{Name: "MT", DaysOfWeek: []string{"Monday", "Tuesday"}, TimeZone: "invalid/timezone", StartTime: "10:00", EndTime: "12:00"},
			}
			Expect(k8sClient.Update(ctx, wc)).To(Succeed())

			By("Reconciling")
			_, err := controllerReconciler.Reconcile(ctx, reconcile.Request{
				NamespacedName: typeNamespacedName,
			})
			Expect(err).NotTo(HaveOccurred())

			By("Checking Status")
			updatedWC := &workloadsv1.WorkloadClass{}
			Eventually(func() bool {
				err := k8sClient.Get(ctx, typeNamespacedName, updatedWC)
				if err != nil {
					return false
				}
				for _, cond := range updatedWC.Status.Conditions {
					if cond.Type == workloadsv1.ConditionTypeValidated {
						return cond.Status == metav1.ConditionFalse &&
							cond.Reason == workloadsv1.ReasonValidationFailed &&
							strings.Contains(cond.Message, "must be a valid IANA time zone name")
					}
				}
				return false
			}, "10s", "1s").Should(BeTrue())
		})

		It("should fail if maxNonDisruptionDays exceeds limit", func() {
			By("updating WorkloadClass with MaxNonDisruptionDurationDays exceeding limit")
			guardrail := &workloadsv1.WorkloadClassGuardrail{}
			Expect(k8sClient.Get(ctx, typeNamespacedNameGuardrail, guardrail)).To(Succeed())

			wc := &workloadsv1.WorkloadClass{}
			Expect(k8sClient.Get(ctx, typeNamespacedName, wc)).To(Succeed())

			wc.Spec.DisruptionPolicy.MaxNonDisruptionDurationDays = guardrail.Spec.Constraints.Disruption.MaxNonDisruptionDurationDays + 1
			Expect(k8sClient.Update(ctx, wc)).To(Succeed())

			By("Reconciling")
			_, err := controllerReconciler.Reconcile(ctx, reconcile.Request{
				NamespacedName: typeNamespacedName,
			})
			Expect(err).NotTo(HaveOccurred())

			By("Checking Status")
			updatedWC := &workloadsv1.WorkloadClass{}
			Eventually(func() bool {
				err := k8sClient.Get(ctx, typeNamespacedName, updatedWC)
				if err != nil {
					return false
				}
				for _, cond := range updatedWC.Status.Conditions {
					if cond.Type == workloadsv1.ConditionTypeValidated {
						return cond.Status == metav1.ConditionFalse &&
							cond.Reason == workloadsv1.ReasonValidationFailed &&
							strings.Contains(cond.Message, "`maxNonDisruptionDurationDays` must be between 1 and 3, inclusive (guardrail limit), got 4")
					}
				}
				return false
			}, "10s", "1s").Should(BeTrue())
		})
		// Calculate readiness
		It("should be ready if EmergencyOverride is set", func() {
			restrictGuardrailDays()

			By("updating WorkloadClass with EmergencyOverride")
			wc := &workloadsv1.WorkloadClass{}
			Expect(k8sClient.Get(ctx, typeNamespacedName, wc)).To(Succeed())
			wc.Spec.DisruptionPolicy.AllowedDisruptionWindows = []workloadsv1.DisruptionWindow{
				{Name: "Emergency", DaysOfWeek: []string{"Friday"}, TimeZone: "America/Los_Angeles", StartTime: "10:00", EndTime: "12:00"},
			}
			wc.Spec.DisruptionPolicy.EmergencyOverride = true
			Expect(k8sClient.Update(ctx, wc)).To(Succeed())

			By("Reconciling")
			controllerReconciler := &WorkloadClassReconciler{
				Client: k8sClient,
				Scheme: k8sClient.Scheme(),
			}
			_, err := controllerReconciler.Reconcile(ctx, reconcile.Request{
				NamespacedName: typeNamespacedName,
			})
			Expect(err).NotTo(HaveOccurred())

			By("Checking Status for violations")
			updatedWC := &workloadsv1.WorkloadClass{}
			Eventually(func() bool {
				err := k8sClient.Get(ctx, typeNamespacedName, updatedWC)
				if err != nil {
					return false
				}
				for _, cond := range updatedWC.Status.Conditions {
					if cond.Type == workloadsv1.ConditionTypeValidated {
						return cond.Status == metav1.ConditionFalse &&
							cond.Reason == workloadsv1.ReasonValidationFailed &&
							strings.Contains(cond.Message, "must contain only 'Sunday', 'Monday', 'Tuesday' (guardrail limit)")
					}
				}
				return false
			}, "10s", "1s").Should(BeTrue())

			By("Checking Status for readiness")
			updatedWC = &workloadsv1.WorkloadClass{}
			Eventually(func() bool {
				err := k8sClient.Get(ctx, typeNamespacedName, updatedWC)
				if err != nil {
					return false
				}
				return updatedWC.Status.MaintenanceReadiness == workloadsv1.ReadinessReady
			}, "10s", "1s").Should(BeTrue())
		})

		It("should be overdue if time since last disruption exceeds max", func() {
			By("updating WorkloadClass with MaxNonDisruptionDurationDays and old last disruption")
			wc := &workloadsv1.WorkloadClass{}
			Expect(k8sClient.Get(ctx, typeNamespacedName, wc)).To(Succeed())
			wc.Spec.DisruptionPolicy.MaxNonDisruptionDurationDays = 2
			Expect(k8sClient.Update(ctx, wc)).To(Succeed())

			Expect(k8sClient.Get(ctx, typeNamespacedName, wc)).To(Succeed())
			wc.Status.LastDisruptionTime = &metav1.Time{
				Time: time.Now().AddDate(0, 0, -4),
			}
			Expect(k8sClient.Status().Update(ctx, wc)).To(Succeed())

			By("Reconciling")
			_, err := controllerReconciler.Reconcile(ctx, reconcile.Request{
				NamespacedName: typeNamespacedName,
			})
			Expect(err).NotTo(HaveOccurred())

			By("Checking Status for readiness")
			updatedWC := &workloadsv1.WorkloadClass{}
			Eventually(func() bool {
				err := k8sClient.Get(ctx, typeNamespacedName, updatedWC)
				if err != nil {
					return false
				}
				return updatedWC.Status.MaintenanceReadiness == workloadsv1.ReadinessOverdue
			}, "10s", "1s").Should(BeTrue())

			By("Verifying an OverdueForMaintenance Warning event was recorded")
			Eventually(fakeRecorder.Events).Should(Receive(ContainSubstring("OverdueForMaintenance")))
		})

		It("should requeue at the overdue deadline when it arrives before the next window", func() {
			notToday := time.Now().AddDate(0, 0, 3).Weekday().String()

			By("Configuring a window 3 days away and a 1-day maxNonDisruptionDurationDays nearly elapsed")
			wc := &workloadsv1.WorkloadClass{}
			Expect(k8sClient.Get(ctx, typeNamespacedName, wc)).To(Succeed())
			wc.Spec.DisruptionPolicy.AllowedDisruptionWindows = []workloadsv1.DisruptionWindow{
				{Name: "later", DaysOfWeek: []string{notToday}, StartTime: "10:00", EndTime: "12:00"},
			}
			wc.Spec.DisruptionPolicy.MaxNonDisruptionDurationDays = 1
			Expect(k8sClient.Update(ctx, wc)).To(Succeed())

			Expect(k8sClient.Get(ctx, typeNamespacedName, wc)).To(Succeed())
			// 23h55m ago => ~5m until 24h overdue deadline, well before the window 3 days away.
			wc.Status.LastDisruptionTime = &metav1.Time{Time: time.Now().Add(-23*time.Hour - 55*time.Minute)}
			Expect(k8sClient.Status().Update(ctx, wc)).To(Succeed())

			By("Reconciling")
			res, err := controllerReconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
			Expect(err).NotTo(HaveOccurred())
			Expect(res.RequeueAfter).To(BeNumerically(">", 0))
			Expect(res.RequeueAfter).To(BeNumerically("<=", 10*time.Minute))
		})

		It("should not be overdue and should not emit an event when maxNonDisruptionDurationDays is unset outside a window", func() {
			notToday := time.Now().UTC().AddDate(0, 0, 3).Weekday().String()

			By("configuring a future disruption window and leaving maxNonDisruptionDurationDays unset (0)")
			wc := &workloadsv1.WorkloadClass{}
			Expect(k8sClient.Get(ctx, typeNamespacedName, wc)).To(Succeed())
			wc.Spec.DisruptionPolicy.AllowedDisruptionWindows = []workloadsv1.DisruptionWindow{
				{Name: "later", DaysOfWeek: []string{notToday}, StartTime: "10:00", EndTime: "12:00"},
			}
			wc.Spec.DisruptionPolicy.MaxNonDisruptionDurationDays = 0
			Expect(k8sClient.Update(ctx, wc)).To(Succeed())

			Expect(k8sClient.Get(ctx, typeNamespacedName, wc)).To(Succeed())
			wc.Status.LastDisruptionTime = &metav1.Time{Time: time.Now().UTC().AddDate(-1, 0, 0)}
			Expect(k8sClient.Status().Update(ctx, wc)).To(Succeed())

			// Drain any prior events before reconciling.
			for len(fakeRecorder.Events) > 0 {
				<-fakeRecorder.Events
			}

			By("Reconciling")
			res, err := controllerReconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
			Expect(err).NotTo(HaveOccurred())
			Expect(res.RequeueAfter).To(BeNumerically(">", 0))

			updatedWC := &workloadsv1.WorkloadClass{}
			Expect(k8sClient.Get(ctx, typeNamespacedName, updatedWC)).To(Succeed())
			Expect(updatedWC.Status.MaintenanceReadiness).To(Equal(workloadsv1.ReadinessNotReady))

			By("Verifying no OverdueForMaintenance event was emitted")
			Consistently(fakeRecorder.Events, "200ms", "50ms").ShouldNot(Receive(ContainSubstring("OverdueForMaintenance")))
		})

		It("should not be ready if not within allowed disruption window", func() {
			notToday := time.Now().AddDate(0, 0, 2).Weekday().String()

			By("creating updating the allowed disruption days in the guardrail")
			guardrail := &workloadsv1.WorkloadClassGuardrail{}
			Expect(k8sClient.Get(ctx, typeNamespacedNameGuardrail, guardrail)).To(Succeed())

			guardrail.Spec.Constraints.Disruption.DaysOfWeek = []string{notToday}
			Expect(k8sClient.Update(ctx, guardrail)).To(Succeed())

			By("updating WorkloadClass with disruption window that is not today")
			wc := &workloadsv1.WorkloadClass{}
			Expect(k8sClient.Get(ctx, typeNamespacedName, wc)).To(Succeed())

			wc.Spec.DisruptionPolicy.AllowedDisruptionWindows = []workloadsv1.DisruptionWindow{
				{Name: "NotToday", DaysOfWeek: []string{notToday}, TimeZone: "America/Los_Angeles", StartTime: "10:00", EndTime: "12:00"},
			}
			Expect(k8sClient.Update(ctx, wc)).To(Succeed())

			By("Reconciling")
			_, err := controllerReconciler.Reconcile(ctx, reconcile.Request{
				NamespacedName: typeNamespacedName,
			})
			Expect(err).NotTo(HaveOccurred())

			By("Checking Status for readiness")
			updatedWC := &workloadsv1.WorkloadClass{}
			Eventually(func() bool {
				err := k8sClient.Get(ctx, typeNamespacedName, updatedWC)
				if err != nil {
					return false
				}
				return updatedWC.Status.MaintenanceReadiness == workloadsv1.ReadinessNotReady
			}, "10s", "1s").Should(BeTrue())
		})

		It("should not be ready if pods haven't run long enough", func() {
			By("updating WorkloadClass with min initial run duration days and pod selector")
			wc := &workloadsv1.WorkloadClass{}
			Expect(k8sClient.Get(ctx, typeNamespacedName, wc)).To(Succeed())
			today := time.Now().Weekday().String()
			wc.Spec.DisruptionPolicy.AllowedDisruptionWindows = []workloadsv1.DisruptionWindow{
				{Name: "Today", DaysOfWeek: []string{today}, TimeZone: "America/Los_Angeles", StartTime: "00:00", EndTime: "23:59"},
			}
			wc.Spec.DisruptionPolicy.MinInitialRunDurationDays = 4
			wc.Spec.PodSelector = &metav1.LabelSelector{
				MatchLabels: podLabels,
			}
			Expect(k8sClient.Update(ctx, wc)).To(Succeed())

			By("Reconciling")
			_, err := controllerReconciler.Reconcile(ctx, reconcile.Request{
				NamespacedName: typeNamespacedName,
			})
			Expect(err).NotTo(HaveOccurred())

			By("Checking Status for readiness")
			updatedWC := &workloadsv1.WorkloadClass{}
			Eventually(func() bool {
				err := k8sClient.Get(ctx, typeNamespacedName, updatedWC)
				if err != nil {
					return false
				}
				return updatedWC.Status.MaintenanceReadiness == workloadsv1.ReadinessNotReady
			}, "10s", "1s").Should(BeTrue())
		})

		It("should not be ready if grace period hasn't been passed for all pods", func() {
			By("updating WorkloadClass with min initial run duration days and pod selector")
			wc := &workloadsv1.WorkloadClass{}
			Expect(k8sClient.Get(ctx, typeNamespacedName, wc)).To(Succeed())
			today := time.Now().Weekday().String()
			wc.Spec.DisruptionPolicy.AllowedDisruptionWindows = []workloadsv1.DisruptionWindow{
				{Name: "Today", DaysOfWeek: []string{today}, TimeZone: "America/Los_Angeles", StartTime: "00:00", EndTime: "23:59"},
			}
			wc.Spec.DisruptionPolicy.MinInitialRunDurationDays = 4
			wc.Spec.DisruptionPolicy.GraceTerminationDurationSeconds = 3600
			wc.Spec.PodSelector = &metav1.LabelSelector{
				MatchLabels: podLabels,
			}
			Expect(k8sClient.Update(ctx, wc)).To(Succeed())

			By("Reconciling")
			_, err := controllerReconciler.Reconcile(ctx, reconcile.Request{
				NamespacedName: typeNamespacedName,
			})
			Expect(err).NotTo(HaveOccurred())

			By("Checking Status for readiness")
			updatedWC := &workloadsv1.WorkloadClass{}
			Eventually(func() bool {
				err := k8sClient.Get(ctx, typeNamespacedName, updatedWC)
				if err != nil {
					return false
				}
				return updatedWC.Status.MaintenanceReadiness == workloadsv1.ReadinessNotReady
			}, "10s", "1s").Should(BeTrue())
		})

		It("should be ready with next window", func() {
			By("updating WorkloadClass with disruption window today")
			wc := &workloadsv1.WorkloadClass{}
			Expect(k8sClient.Get(ctx, typeNamespacedName, wc)).To(Succeed())

			today := time.Now().Weekday().String()
			wc.Spec.DisruptionPolicy.AllowedDisruptionWindows = []workloadsv1.DisruptionWindow{
				{Name: "Today", DaysOfWeek: []string{today}, TimeZone: "America/Los_Angeles", StartTime: "00:00", EndTime: "23:59"},
			}
			wc.Spec.PodSelector = &metav1.LabelSelector{
				MatchLabels: podLabels,
			}
			Expect(k8sClient.Update(ctx, wc)).To(Succeed())

			By("Reconciling")
			_, err := controllerReconciler.Reconcile(ctx, reconcile.Request{
				NamespacedName: typeNamespacedName,
			})
			Expect(err).NotTo(HaveOccurred())

			By("Checking Status for readiness")
			updatedWC := &workloadsv1.WorkloadClass{}
			Eventually(func() bool {
				err := k8sClient.Get(ctx, typeNamespacedName, updatedWC)
				if err != nil {
					return false
				}
				return updatedWC.Status.MaintenanceReadiness == workloadsv1.ReadinessReady
			}, "30s", "1s").Should(BeTrue())
		})

		It("should report SelectorOverlap when another WorkloadClass has an overlapping selector, and keep protecting its Pods", func() {
			By("Creating another WorkloadClass with a more specific, overlapping selector")
			overlapKey := types.NamespacedName{Name: "wc-overlapping-selector", Namespace: defaultNamespace}
			wcOverlap := &workloadsv1.WorkloadClass{
				ObjectMeta: metav1.ObjectMeta{
					Name:      overlapKey.Name,
					Namespace: defaultNamespace,
				},
				Spec: workloadsv1.WorkloadClassSpec{
					PodSelector: &metav1.LabelSelector{
						MatchLabels: map[string]string{"duck-duck": "goose", "tier": "web"},
					},
					DisruptionPolicy: workloadsv1.DisruptionPolicy{
						MaxNonDisruptionDurationDays: 1,
					},
				},
			}
			Expect(k8sClient.Create(ctx, wcOverlap)).To(Succeed())
			defer func() {
				_ = k8sClient.Delete(ctx, wcOverlap)
			}()

			By("Updating the first WorkloadClass to select the Pod")
			wc := &workloadsv1.WorkloadClass{}
			Expect(k8sClient.Get(ctx, typeNamespacedName, wc)).To(Succeed())
			wc.Spec.PodSelector = &metav1.LabelSelector{
				MatchLabels: map[string]string{"duck-duck": "goose"},
			}
			Expect(k8sClient.Update(ctx, wc)).To(Succeed())

			By("Reconciling both WorkloadClasses")
			for _, key := range []types.NamespacedName{typeNamespacedName, overlapKey} {
				_, err := controllerReconciler.Reconcile(ctx, reconcile.Request{NamespacedName: key})
				Expect(err).NotTo(HaveOccurred())
			}

			By("Verifying both WorkloadClasses report SelectorOverlap")
			for key, other := range map[types.NamespacedName]string{
				typeNamespacedName: overlapKey.Name,
				overlapKey:         workloadClassName,
			} {
				updated := &workloadsv1.WorkloadClass{}
				Expect(k8sClient.Get(ctx, key, updated)).To(Succeed())
				cond := meta.FindStatusCondition(updated.Status.Conditions, workloadsv1.ConditionTypeValidated)
				Expect(cond).NotTo(BeNil())
				Expect(cond.Status).To(Equal(metav1.ConditionFalse))
				Expect(cond.Reason).To(Equal(workloadsv1.ReasonSelectorOverlap))
				Expect(cond.Message).To(Equal("`podSelector` must not select the same Pods as another WorkloadClass in the namespace, " +
					"but it overlaps with the `podSelector` of '" + other + "'"))
			}

			By("Verifying the Pod's best-match WorkloadClass still creates its PDB")
			pdb := &policyv1.PodDisruptionBudget{}
			Eventually(func() error {
				return k8sClient.Get(ctx, types.NamespacedName{Name: utils.PDBName(podName), Namespace: defaultNamespace}, pdb)
			}, "10s", "1s").Should(Succeed())
			Expect(metav1.GetControllerOf(pdb).Name).To(Equal(workloadClassName))
		})

		// PDB Reconciliation Tests
		podPDBKey := types.NamespacedName{Name: utils.PDBName(podName), Namespace: defaultNamespace}

		selectPod := func() {
			GinkgoHelper()
			wc := &workloadsv1.WorkloadClass{}
			Expect(k8sClient.Get(ctx, typeNamespacedName, wc)).To(Succeed())
			wc.Spec.PodSelector = &metav1.LabelSelector{MatchLabels: podLabels}
			Expect(k8sClient.Update(ctx, wc)).To(Succeed())
		}

		reconcileWC := func(key types.NamespacedName) {
			GinkgoHelper()
			_, err := controllerReconciler.Reconcile(ctx, reconcile.Request{NamespacedName: key})
			Expect(err).NotTo(HaveOccurred())
		}

		It("should create a Per-Pod PDB for each governed Pod when successfully reconciled", func() {
			selectPod()

			By("Reconciling")
			reconcileWC(typeNamespacedName)

			By("Verifying the Pod's PDB was created and selects only that Pod")
			pod := &corev1.Pod{}
			Expect(k8sClient.Get(ctx, typeNamespacedNamePod, pod)).To(Succeed())
			Expect(pod.Labels).To(HaveKeyWithValue(utils.PodUIDLabel, string(pod.UID)))

			pdb := &policyv1.PodDisruptionBudget{}
			Eventually(func() error {
				return k8sClient.Get(ctx, podPDBKey, pdb)
			}, "10s", "1s").Should(Succeed(), "Failed to find PDB %s", podPDBKey.Name)

			Expect(pdb.Spec.Selector.MatchLabels).To(Equal(map[string]string{utils.PodUIDLabel: string(pod.UID)}))
			Expect(pdb.Spec.UnhealthyPodEvictionPolicy).NotTo(BeNil())
			Expect(*pdb.Spec.UnhealthyPodEvictionPolicy).To(Equal(policyv1.AlwaysAllow))
			Expect(metav1.GetControllerOf(pdb).Name).To(Equal(workloadClassName))

			By("Verifying MatchedPods=True and ShadowedByUserPDB=False conditions")
			updatedWC := &workloadsv1.WorkloadClass{}
			Expect(k8sClient.Get(ctx, typeNamespacedName, updatedWC)).To(Succeed())
			matchedCond := meta.FindStatusCondition(updatedWC.Status.Conditions, workloadsv1.ConditionTypeMatchedPods)
			Expect(matchedCond).NotTo(BeNil())
			Expect(matchedCond.Status).To(Equal(metav1.ConditionTrue))
			Expect(matchedCond.Reason).To(Equal(workloadsv1.ReasonPodsMatched))
			shadowedCond := meta.FindStatusCondition(updatedWC.Status.Conditions, workloadsv1.ConditionTypeShadowedByUserPDB)
			Expect(shadowedCond).NotTo(BeNil())
			Expect(shadowedCond.Status).To(Equal(metav1.ConditionFalse))
			Expect(shadowedCond.Reason).To(Equal(workloadsv1.ReasonNotShadowed))
		})

		It("should report MatchedPods=False when selector matches zero active Pods", func() {
			wc := &workloadsv1.WorkloadClass{}
			Expect(k8sClient.Get(ctx, typeNamespacedName, wc)).To(Succeed())
			wc.Spec.PodSelector = &metav1.LabelSelector{MatchLabels: map[string]string{"app": "nonexistent"}}
			Expect(k8sClient.Update(ctx, wc)).To(Succeed())

			reconcileWC(typeNamespacedName)

			updatedWC := &workloadsv1.WorkloadClass{}
			Expect(k8sClient.Get(ctx, typeNamespacedName, updatedWC)).To(Succeed())
			matchedCond := meta.FindStatusCondition(updatedWC.Status.Conditions, workloadsv1.ConditionTypeMatchedPods)
			Expect(matchedCond).NotTo(BeNil())
			Expect(matchedCond.Status).To(Equal(metav1.ConditionFalse))
			Expect(matchedCond.Reason).To(Equal(workloadsv1.ReasonZeroMatchedPods))
		})

		It("should set ShadowedByUserPDB=True and emit a warning event when a user PDB covers a matched Pod", func() {
			selectPod()

			userPDB := &policyv1.PodDisruptionBudget{
				ObjectMeta: metav1.ObjectMeta{Name: "custom-user-pdb", Namespace: defaultNamespace},
				Spec: policyv1.PodDisruptionBudgetSpec{
					Selector: &metav1.LabelSelector{MatchLabels: podLabels},
				},
			}
			Expect(k8sClient.Create(ctx, userPDB)).To(Succeed())
			DeferCleanup(func() {
				_ = k8sClient.Delete(ctx, userPDB)
			})

			reconcileWC(typeNamespacedName)

			updatedWC := &workloadsv1.WorkloadClass{}
			Expect(k8sClient.Get(ctx, typeNamespacedName, updatedWC)).To(Succeed())
			shadowedCond := meta.FindStatusCondition(updatedWC.Status.Conditions, workloadsv1.ConditionTypeShadowedByUserPDB)
			Expect(shadowedCond).NotTo(BeNil())
			Expect(shadowedCond.Status).To(Equal(metav1.ConditionTrue))
			Expect(shadowedCond.Reason).To(Equal(workloadsv1.ReasonShadowedByUserPDB))
			Eventually(fakeRecorder.Events).Should(Receive(And(
				ContainSubstring(workloadsv1.ReasonShadowedByUserPDB),
				ContainSubstring("'custom-user-pdb'"),
			)))

			By("Reconciling a second time while still shadowed should not emit a duplicate event")
			reconcileWC(typeNamespacedName)
			Consistently(fakeRecorder.Events, "200ms", "50ms").ShouldNot(Receive(ContainSubstring(workloadsv1.ReasonShadowedByUserPDB)))

			Expect(k8sClient.Delete(ctx, userPDB)).To(Succeed())
			reconcileWC(typeNamespacedName)

			Expect(k8sClient.Get(ctx, typeNamespacedName, updatedWC)).To(Succeed())
			shadowedCond = meta.FindStatusCondition(updatedWC.Status.Conditions, workloadsv1.ConditionTypeShadowedByUserPDB)
			Expect(shadowedCond).NotTo(BeNil())
			Expect(shadowedCond.Status).To(Equal(metav1.ConditionFalse))
			Expect(shadowedCond.Reason).To(Equal(workloadsv1.ReasonNotShadowed))
		})

		It("should enforce IfHealthyBudget when NotReady and honor configured UnhealthyPodEvictionPolicy when Ready", func() {
			notToday := time.Now().AddDate(0, 0, 2).Weekday().String()
			alwaysAllow := policyv1.AlwaysAllow
			ifHealthy := policyv1.IfHealthyBudget

			wc := &workloadsv1.WorkloadClass{}
			Expect(k8sClient.Get(ctx, typeNamespacedName, wc)).To(Succeed())
			wc.Spec.PodSelector = &metav1.LabelSelector{MatchLabels: podLabels}
			wc.Spec.DisruptionPolicy.AllowedDisruptionWindows = []workloadsv1.DisruptionWindow{
				{Name: "NotToday", DaysOfWeek: []string{notToday}, TimeZone: "UTC", StartTime: "00:00", EndTime: "23:59"},
			}
			wc.Spec.DisruptionPolicy.UnhealthyPodEvictionPolicy = &alwaysAllow
			Expect(k8sClient.Update(ctx, wc)).To(Succeed())

			reconcileWC(typeNamespacedName)
			pdb := &policyv1.PodDisruptionBudget{}
			Eventually(func() error { return k8sClient.Get(ctx, podPDBKey, pdb) }, "10s", "1s").Should(Succeed())
			Expect(pdb.Spec.MaxUnavailable.IntVal).To(Equal(int32(0)))
			Expect(*pdb.Spec.UnhealthyPodEvictionPolicy).To(Equal(policyv1.IfHealthyBudget))

			Expect(k8sClient.Get(ctx, typeNamespacedName, wc)).To(Succeed())
			wc.Spec.DisruptionPolicy.AllowedDisruptionWindows = nil
			wc.Spec.DisruptionPolicy.UnhealthyPodEvictionPolicy = &ifHealthy
			Expect(k8sClient.Update(ctx, wc)).To(Succeed())

			reconcileWC(typeNamespacedName)
			Eventually(func() (policyv1.UnhealthyPodEvictionPolicyType, error) {
				if err := k8sClient.Get(ctx, podPDBKey, pdb); err != nil {
					return "", err
				}
				return *pdb.Spec.UnhealthyPodEvictionPolicy, nil
			}, "10s", "1s").Should(Equal(policyv1.IfHealthyBudget))
			Expect(pdb.Spec.MaxUnavailable.StrVal).To(Equal("100%"))
		})

		It("should open the PDBs instead of deleting them if validation fails", func() {
			selectPod()

			By("First reconciling to ensure the PDB is created initially")
			reconcileWC(typeNamespacedName)
			Eventually(func() error {
				return k8sClient.Get(ctx, podPDBKey, &policyv1.PodDisruptionBudget{})
			}, "10s", "1s").Should(Succeed())

			By("Making the WorkloadClass invalid (exceeding guardrails)")
			wc := &workloadsv1.WorkloadClass{}
			Expect(k8sClient.Get(ctx, typeNamespacedName, wc)).To(Succeed())
			wc.Spec.DisruptionPolicy.MaxNonDisruptionDurationDays = 100 // Break validation
			Expect(k8sClient.Update(ctx, wc)).To(Succeed())

			By("Reconciling again")
			reconcileWC(typeNamespacedName)

			By("Verifying the PDB was opened because of validation failure")
			Eventually(func() (string, error) {
				pdb := &policyv1.PodDisruptionBudget{}
				if err := k8sClient.Get(ctx, podPDBKey, pdb); err != nil {
					return "", err
				}
				return pdb.Spec.MaxUnavailable.String(), nil
			}, "10s", "1s").Should(Equal("100%"))
		})

		It("should hand the Pod's PDB over to the namespace's enforced WorkloadClass", func() {
			selectPod()

			By("First reconciling to ensure the PDB is created initially")
			reconcileWC(typeNamespacedName)
			Eventually(func() error {
				return k8sClient.Get(ctx, podPDBKey, &policyv1.PodDisruptionBudget{})
			}, "10s", "1s").Should(Succeed())

			By("Creating another WorkloadClass and setting it as the namespace's enforced WorkloadClass")
			defaultWCKey := types.NamespacedName{Name: "some-other-class", Namespace: defaultNamespace}
			enforcedWC := &workloadsv1.WorkloadClass{
				ObjectMeta: metav1.ObjectMeta{Name: defaultWCKey.Name, Namespace: defaultNamespace},
				Spec: workloadsv1.WorkloadClassSpec{
					DisruptionPolicy: workloadsv1.DisruptionPolicy{MaxNonDisruptionDurationDays: 1},
				},
			}
			Expect(k8sClient.Create(ctx, enforcedWC)).To(Succeed())

			ns := &corev1.Namespace{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: defaultNamespace}, ns)).To(Succeed())
			if ns.Labels == nil {
				ns.Labels = make(map[string]string)
			}
			ns.Labels[workloadsv1.EnforcedClassLabel] = defaultWCKey.Name
			Expect(k8sClient.Update(ctx, ns)).To(Succeed())

			defer func() {
				_ = k8sClient.Delete(ctx, enforcedWC)
				_ = k8sClient.Get(ctx, types.NamespacedName{Name: defaultNamespace}, ns)
				delete(ns.Labels, workloadsv1.EnforcedClassLabel)
				_ = k8sClient.Update(ctx, ns)
			}()

			By("Reconciling the namespace's enforced WorkloadClass, which adopts the PDB")
			reconcileWC(defaultWCKey)
			Eventually(func() (string, error) {
				pdb := &policyv1.PodDisruptionBudget{}
				if err := k8sClient.Get(ctx, podPDBKey, pdb); err != nil {
					return "", err
				}
				return metav1.GetControllerOf(pdb).Name, nil
			}, "10s", "1s").Should(Equal(defaultWCKey.Name))

			By("Reconciling the original WorkloadClass, which no longer touches the PDB")
			reconcileWC(typeNamespacedName)
			pdb := &policyv1.PodDisruptionBudget{}
			Expect(k8sClient.Get(ctx, podPDBKey, pdb)).To(Succeed())
			Expect(metav1.GetControllerOf(pdb).Name).To(Equal(defaultWCKey.Name))
		})

		It("should set PlacementPluginAttached=False and Validated=False when InfrastructureProfileRef is set and plugin has not attached", func() {
			By("Updating WorkloadClass with an InfrastructureProfileRef")
			wc := &workloadsv1.WorkloadClass{}
			Expect(k8sClient.Get(ctx, typeNamespacedName, wc)).To(Succeed())
			wc.Spec.InfrastructureProfileRef = &workloadsv1.InfrastructureProfileReference{
				Group: "workloads.gke.io",
				Kind:  "GKESpotPlacementPolicy",
				Name:  "gke-t2d-spot-profile",
			}
			Expect(k8sClient.Update(ctx, wc)).To(Succeed())

			By("Reconciling")
			_, err := controllerReconciler.Reconcile(ctx, reconcile.Request{
				NamespacedName: typeNamespacedName,
			})
			Expect(err).NotTo(HaveOccurred())

			By("Verifying PlacementPluginAttached is False (PluginPending) and Validated is False")
			updatedWC := &workloadsv1.WorkloadClass{}
			Expect(k8sClient.Get(ctx, typeNamespacedName, updatedWC)).To(Succeed())

			pluginCond := meta.FindStatusCondition(updatedWC.Status.Conditions, workloadsv1.ConditionTypePlacementPluginAttached)
			Expect(pluginCond).NotTo(BeNil())
			Expect(pluginCond.Status).To(Equal(metav1.ConditionFalse))
			Expect(pluginCond.Reason).To(Equal(workloadsv1.ReasonPluginPending))
			Expect(pluginCond.Message).To(ContainSubstring("Waiting for plugin controller to reconcile GKESpotPlacementPolicy"))
			Expect(pluginCond.ObservedGeneration).To(Equal(updatedWC.Generation))

			validatedCond := meta.FindStatusCondition(updatedWC.Status.Conditions, workloadsv1.ConditionTypeValidated)
			Expect(validatedCond).NotTo(BeNil())
			Expect(validatedCond.Status).To(Equal(metav1.ConditionFalse))
			Expect(validatedCond.Reason).To(Equal(workloadsv1.ReasonValidationFailed))
			Expect(validatedCond.Message).To(ContainSubstring("WorkloadClass references an infrastructure profile, but the plugin has not attached"))

			By("Verifying no PDB is created while plugin has not attached")
			err = k8sClient.Get(ctx, podPDBKey, &policyv1.PodDisruptionBudget{})
			Expect(errors.IsNotFound(err)).To(BeTrue())
		})

		It("should keep disruption protection active when placement validation fails or plugin is pending", func() {
			notToday := time.Now().AddDate(0, 0, 2).Weekday().String()
			wc := &workloadsv1.WorkloadClass{}
			Expect(k8sClient.Get(ctx, typeNamespacedName, wc)).To(Succeed())
			wc.Spec.PodSelector = &metav1.LabelSelector{MatchLabels: podLabels}
			wc.Spec.DisruptionPolicy.AllowedDisruptionWindows = []workloadsv1.DisruptionWindow{
				{Name: "NotToday", DaysOfWeek: []string{notToday}, TimeZone: "UTC", StartTime: "00:00", EndTime: "23:59"},
			}
			wc.Spec.InfrastructureProfileRef = &workloadsv1.InfrastructureProfileReference{
				Group: "workloads.gke.io",
				Kind:  "GKESpotPlacementPolicy",
				Name:  "missing-spot-profile",
			}
			Expect(k8sClient.Update(ctx, wc)).To(Succeed())

			reconcileWC(typeNamespacedName)

			updatedWC := &workloadsv1.WorkloadClass{}
			Expect(k8sClient.Get(ctx, typeNamespacedName, updatedWC)).To(Succeed())

			disruptionCond := meta.FindStatusCondition(updatedWC.Status.Conditions, workloadsv1.ConditionTypeDisruptionValidated)
			Expect(disruptionCond).NotTo(BeNil())
			Expect(disruptionCond.Status).To(Equal(metav1.ConditionTrue))

			placementCond := meta.FindStatusCondition(updatedWC.Status.Conditions, workloadsv1.ConditionTypePlacementValidated)
			Expect(placementCond).NotTo(BeNil())
			Expect(placementCond.Status).To(Equal(metav1.ConditionFalse))

			validatedCond := meta.FindStatusCondition(updatedWC.Status.Conditions, workloadsv1.ConditionTypeValidated)
			Expect(validatedCond).NotTo(BeNil())
			Expect(validatedCond.Status).To(Equal(metav1.ConditionFalse))

			By("Verifying the Per-Pod PDB is still created and closed despite PlacementValidated=False")
			pdb := &policyv1.PodDisruptionBudget{}
			Eventually(func() error { return k8sClient.Get(ctx, podPDBKey, pdb) }, "10s", "1s").Should(Succeed())
			Expect(pdb.Spec.MaxUnavailable.IntVal).To(Equal(int32(0)))
		})

		It("should keep PlacementValidated=True when only disruption guardrail validation fails", func() {
			wc := &workloadsv1.WorkloadClass{}
			Expect(k8sClient.Get(ctx, typeNamespacedName, wc)).To(Succeed())
			wc.Spec.PodSelector = &metav1.LabelSelector{MatchLabels: podLabels}
			wc.Spec.DisruptionPolicy.MaxNonDisruptionDurationDays = 100 // Exceeds guardrail limit
			wc.Spec.CapacityStrategy = &workloadsv1.CapacityStrategy{Type: workloadsv1.SpotPlacementTypeSpot}
			Expect(k8sClient.Update(ctx, wc)).To(Succeed())

			reconcileWC(typeNamespacedName)

			updatedWC := &workloadsv1.WorkloadClass{}
			Expect(k8sClient.Get(ctx, typeNamespacedName, updatedWC)).To(Succeed())

			disruptionCond := meta.FindStatusCondition(updatedWC.Status.Conditions, workloadsv1.ConditionTypeDisruptionValidated)
			Expect(disruptionCond).NotTo(BeNil())
			Expect(disruptionCond.Status).To(Equal(metav1.ConditionFalse))

			placementCond := meta.FindStatusCondition(updatedWC.Status.Conditions, workloadsv1.ConditionTypePlacementValidated)
			Expect(placementCond).NotTo(BeNil())
			Expect(placementCond.Status).To(Equal(metav1.ConditionTrue))

			validatedCond := meta.FindStatusCondition(updatedWC.Status.Conditions, workloadsv1.ConditionTypeValidated)
			Expect(validatedCond).NotTo(BeNil())
			Expect(validatedCond.Status).To(Equal(metav1.ConditionFalse))
		})

		It("should preserve PlacementPluginAttached=True, mark Validated=True, and create PDB when plugin has attached for current generation", func() {
			By("Updating WorkloadClass with an InfrastructureProfileRef and a PodSelector matching the Pod")
			wc := &workloadsv1.WorkloadClass{}
			Expect(k8sClient.Get(ctx, typeNamespacedName, wc)).To(Succeed())
			wc.Spec.InfrastructureProfileRef = &workloadsv1.InfrastructureProfileReference{
				Group: "workloads.gke.io",
				Kind:  "GKESpotPlacementPolicy",
				Name:  "gke-t2d-spot-profile",
			}
			wc.Spec.PodSelector = &metav1.LabelSelector{MatchLabels: podLabels}
			Expect(k8sClient.Update(ctx, wc)).To(Succeed())

			By("Simulating the plugin controller attaching for the current generation")
			Expect(k8sClient.Get(ctx, typeNamespacedName, wc)).To(Succeed())
			meta.SetStatusCondition(&wc.Status.Conditions, metav1.Condition{
				Type:               workloadsv1.ConditionTypePlacementPluginAttached,
				Status:             metav1.ConditionTrue,
				Reason:             workloadsv1.ReasonProfileResolved,
				Message:            "GKESpotPlacementPolicy gke-t2d-spot-profile attached",
				ObservedGeneration: wc.Generation,
				LastTransitionTime: metav1.Now(),
			})
			Expect(k8sClient.Status().Update(ctx, wc)).To(Succeed())

			By("Reconciling")
			_, err := controllerReconciler.Reconcile(ctx, reconcile.Request{
				NamespacedName: typeNamespacedName,
			})
			Expect(err).NotTo(HaveOccurred())

			By("Verifying PlacementPluginAttached remains True and Validated is True")
			updatedWC := &workloadsv1.WorkloadClass{}
			Expect(k8sClient.Get(ctx, typeNamespacedName, updatedWC)).To(Succeed())

			pluginCond := meta.FindStatusCondition(updatedWC.Status.Conditions, workloadsv1.ConditionTypePlacementPluginAttached)
			Expect(pluginCond).NotTo(BeNil())
			Expect(pluginCond.Status).To(Equal(metav1.ConditionTrue))
			Expect(pluginCond.Reason).To(Equal(workloadsv1.ReasonProfileResolved))

			validatedCond := meta.FindStatusCondition(updatedWC.Status.Conditions, workloadsv1.ConditionTypeValidated)
			Expect(validatedCond).NotTo(BeNil())
			Expect(validatedCond.Status).To(Equal(metav1.ConditionTrue))
			Expect(validatedCond.Reason).To(Equal(workloadsv1.ReasonValidationPassed))

			By("Verifying the PDB is created")
			Eventually(func() error {
				return k8sClient.Get(ctx, podPDBKey, &policyv1.PodDisruptionBudget{})
			}, "10s", "1s").Should(Succeed())
		})

		It("should transition Validated through PluginPending -> PluginResolutionFailed -> ProfileResolved", func() {
			By("Step 1: Updating WorkloadClass with an InfrastructureProfileRef")
			wc := &workloadsv1.WorkloadClass{}
			Expect(k8sClient.Get(ctx, typeNamespacedName, wc)).To(Succeed())
			wc.Spec.InfrastructureProfileRef = &workloadsv1.InfrastructureProfileReference{
				Group: "workloads.gke.io",
				Kind:  "GKESpotPlacementPolicy",
				Name:  "gke-t2d-spot-profile",
			}
			Expect(k8sClient.Update(ctx, wc)).To(Succeed())

			By("Step 2: Reconciling sets initial PlacementPluginAttached=False (PluginPending) and Validated=False")
			_, err := controllerReconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
			Expect(err).NotTo(HaveOccurred())

			Expect(k8sClient.Get(ctx, typeNamespacedName, wc)).To(Succeed())
			validatedCond := meta.FindStatusCondition(wc.Status.Conditions, workloadsv1.ConditionTypeValidated)
			Expect(validatedCond).NotTo(BeNil())
			Expect(validatedCond.Status).To(Equal(metav1.ConditionFalse))
			Expect(validatedCond.Message).To(Equal("WorkloadClass references an infrastructure profile, but the plugin has not attached: Waiting for plugin controller to reconcile GKESpotPlacementPolicy"))

			By("Step 3: Plugin fails to attach and sets PlacementPluginAttached=False (PluginResolutionFailed)")
			meta.SetStatusCondition(&wc.Status.Conditions, metav1.Condition{
				Type:               workloadsv1.ConditionTypePlacementPluginAttached,
				Status:             metav1.ConditionFalse,
				Reason:             workloadsv1.ReasonPluginResolutionFailed,
				Message:            "GKESpotPlacementPolicy 'gke-t2d-spot-profile' not found",
				ObservedGeneration: wc.Generation,
				LastTransitionTime: metav1.Now(),
			})
			Expect(k8sClient.Status().Update(ctx, wc)).To(Succeed())

			By("Step 4: Reconciling updates Validated=False with the plugin resolution failure message")
			_, err = controllerReconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
			Expect(err).NotTo(HaveOccurred())

			Expect(k8sClient.Get(ctx, typeNamespacedName, wc)).To(Succeed())
			validatedCond = meta.FindStatusCondition(wc.Status.Conditions, workloadsv1.ConditionTypeValidated)
			Expect(validatedCond).NotTo(BeNil())
			Expect(validatedCond.Status).To(Equal(metav1.ConditionFalse))
			Expect(validatedCond.Message).To(Equal("WorkloadClass references an infrastructure profile, but the plugin has not attached: GKESpotPlacementPolicy 'gke-t2d-spot-profile' not found"))

			By("Step 5: Plugin succeeds attaching and sets PlacementPluginAttached=True (ProfileResolved)")
			meta.SetStatusCondition(&wc.Status.Conditions, metav1.Condition{
				Type:               workloadsv1.ConditionTypePlacementPluginAttached,
				Status:             metav1.ConditionTrue,
				Reason:             workloadsv1.ReasonProfileResolved,
				Message:            "GKESpotPlacementPolicy 'gke-t2d-spot-profile' attached",
				ObservedGeneration: wc.Generation,
				LastTransitionTime: metav1.Now(),
			})
			Expect(k8sClient.Status().Update(ctx, wc)).To(Succeed())

			By("Step 6: Reconciling clears the placement violation and marks Validated=True")
			_, err = controllerReconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
			Expect(err).NotTo(HaveOccurred())

			Expect(k8sClient.Get(ctx, typeNamespacedName, wc)).To(Succeed())
			validatedCond = meta.FindStatusCondition(wc.Status.Conditions, workloadsv1.ConditionTypeValidated)
			Expect(validatedCond).NotTo(BeNil())
			Expect(validatedCond.Status).To(Equal(metav1.ConditionTrue))
			Expect(validatedCond.Reason).To(Equal(workloadsv1.ReasonValidationPassed))
			Expect(validatedCond.Message).To(Equal("WorkloadClass adheres to all Guardrail constraints"))
		})

		It("should mark WorkloadClass Ready and open its Per-Pod PDB when a Guardrail enables cluster-wide EmergencyOverride", func() {
			notToday := time.Now().AddDate(0, 0, 2).Weekday().String()
			wc := &workloadsv1.WorkloadClass{}
			Expect(k8sClient.Get(ctx, typeNamespacedName, wc)).To(Succeed())
			wc.Spec.PodSelector = &metav1.LabelSelector{MatchLabels: podLabels}
			wc.Spec.DisruptionPolicy.AllowedDisruptionWindows = []workloadsv1.DisruptionWindow{
				{Name: "NotToday", DaysOfWeek: []string{notToday}, TimeZone: "UTC", StartTime: "00:00", EndTime: "23:59"},
			}
			Expect(k8sClient.Update(ctx, wc)).To(Succeed())

			reconcileWC(typeNamespacedName)
			pdb := &policyv1.PodDisruptionBudget{}
			Eventually(func() error { return k8sClient.Get(ctx, podPDBKey, pdb) }, "10s", "1s").Should(Succeed())
			Expect(pdb.Spec.MaxUnavailable.IntVal).To(Equal(int32(0)))

			By("Enabling cluster-wide EmergencyOverride on the WorkloadClassGuardrail")
			guardrail := &workloadsv1.WorkloadClassGuardrail{}
			Expect(k8sClient.Get(ctx, typeNamespacedNameGuardrail, guardrail)).To(Succeed())
			guardrail.Spec.Constraints.Disruption.EmergencyOverride = true
			Expect(k8sClient.Update(ctx, guardrail)).To(Succeed())

			reconcileWC(typeNamespacedName)
			updatedWC := &workloadsv1.WorkloadClass{}
			Expect(k8sClient.Get(ctx, typeNamespacedName, updatedWC)).To(Succeed())
			Expect(updatedWC.Status.MaintenanceReadiness).To(Equal(workloadsv1.ReadinessReady))

			Eventually(func() (string, error) {
				if err := k8sClient.Get(ctx, podPDBKey, pdb); err != nil {
					return "", err
				}
				return pdb.Spec.MaxUnavailable.StrVal, nil
			}, "10s", "1s").Should(Equal("100%"))
		})

		It("should use cache in steady state and retry real envtest 409 conflicts on status and PDB via APIReader", func() {
			wc := &workloadsv1.WorkloadClass{}
			Expect(k8sClient.Get(ctx, typeNamespacedName, wc)).To(Succeed())
			wc.Spec.PodSelector = &metav1.LabelSelector{MatchLabels: podLabels}
			Expect(k8sClient.Update(ctx, wc)).To(Succeed())

			liveReader := &countingReader{Reader: k8sClient}
			r := &WorkloadClassReconciler{
				Client: k8sClient, APIReader: liveReader, Scheme: k8sClient.Scheme(), Recorder: events.NewFakeRecorder(10),
			}
			_, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
			Expect(err).NotTo(HaveOccurred())
			_, err = r.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
			Expect(err).NotTo(HaveOccurred())
			Expect(liveReader.gets).To(BeZero())

			staleWC := &workloadsv1.WorkloadClass{}
			Expect(k8sClient.Get(ctx, typeNamespacedName, staleWC)).To(Succeed())
			staleWC.Spec.DisruptionPolicy.MinInitialRunDurationDays = 1
			Expect(k8sClient.Update(ctx, staleWC)).To(Succeed())
			stalePDB := &policyv1.PodDisruptionBudget{}
			Expect(k8sClient.Get(ctx, podPDBKey, stalePDB)).To(Succeed())

			liveWC := staleWC.DeepCopy()
			meta.SetStatusCondition(&liveWC.Status.Conditions, metav1.Condition{
				Type: workloadsv1.ConditionTypeInFallback, Status: metav1.ConditionTrue,
				Reason: workloadsv1.ReasonFallbackActive, Message: "concurrent update",
				ObservedGeneration: liveWC.Generation, LastTransitionTime: metav1.Now(),
			})
			Expect(k8sClient.Status().Update(ctx, liveWC)).To(Succeed())
			livePDB := stalePDB.DeepCopy()
			livePDB.Annotations = map[string]string{"test/concurrent": "1"}
			Expect(k8sClient.Update(ctx, livePDB)).To(Succeed())

			r.Client = &staleCacheClient{Client: k8sClient, stale: []client.Object{staleWC, stalePDB}}
			_, err = r.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
			Expect(err).NotTo(HaveOccurred())
			Expect(liveReader.gets).To(Equal(2))

			updatedWC := &workloadsv1.WorkloadClass{}
			Expect(k8sClient.Get(ctx, typeNamespacedName, updatedWC)).To(Succeed())
			Expect(meta.IsStatusConditionTrue(updatedWC.Status.Conditions, workloadsv1.ConditionTypeInFallback)).To(BeTrue())
			Expect(updatedWC.Status.MaintenanceReadiness).To(Equal(workloadsv1.ReadinessNotReady))

			updatedPDB := &policyv1.PodDisruptionBudget{}
			Expect(k8sClient.Get(ctx, podPDBKey, updatedPDB)).To(Succeed())
			Expect(updatedPDB.Annotations).To(HaveKeyWithValue("test/concurrent", "1"))
			Expect(updatedPDB.Spec.MaxUnavailable.IntVal).To(BeZero())
		})

		It("should skip stale status update when spec generation changes concurrently", func() {
			stale := &workloadsv1.WorkloadClass{}
			Expect(k8sClient.Get(ctx, typeNamespacedName, stale)).To(Succeed())
			live := stale.DeepCopy()
			live.Spec.DisruptionPolicy.MaxNonDisruptionDurationDays = 2
			Expect(k8sClient.Update(ctx, live)).To(Succeed())

			liveReader := &countingReader{Reader: k8sClient}
			r := &WorkloadClassReconciler{
				Client:    &staleCacheClient{Client: k8sClient, stale: []client.Object{stale}},
				APIReader: liveReader, Scheme: k8sClient.Scheme(), Recorder: events.NewFakeRecorder(10),
			}
			_, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
			Expect(err).NotTo(HaveOccurred())
			Expect(liveReader.gets).To(Equal(1))

			updated := &workloadsv1.WorkloadClass{}
			Expect(k8sClient.Get(ctx, typeNamespacedName, updated)).To(Succeed())
			Expect(meta.FindStatusCondition(updated.Status.Conditions, workloadsv1.ConditionTypeValidated)).To(BeNil())
		})

		It("should reject a WorkloadClass that specifies both maxUnavailable and minAvailable", func() {
			one := intstr.FromInt32(1)
			two := intstr.FromInt32(2)
			invalid := &workloadsv1.WorkloadClass{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "invalid-both-pacing-fields",
					Namespace: defaultNamespace,
				},
				Spec: workloadsv1.WorkloadClassSpec{
					DisruptionPolicy: workloadsv1.DisruptionPolicy{
						MaxUnavailable: &one,
						MinAvailable:   &two,
					},
				},
			}
			err := k8sClient.Create(ctx, invalid)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("maxUnavailable and minAvailable are mutually exclusive"))
		})

		It("should reject malformed or negative maxUnavailable/minAvailable via CEL validation", func() {
			cases := []struct {
				name string
				val  intstr.IntOrString
			}{
				{name: "neg-int", val: intstr.FromInt32(-1)},
				{name: "bare-string", val: intstr.FromString("25")},
				{name: "alpha-pct", val: intstr.FromString("abc%")},
				{name: "over-100-pct", val: intstr.FromString("150%")},
			}
			for _, tc := range cases {
				v := tc.val
				wcMax := &workloadsv1.WorkloadClass{
					ObjectMeta: metav1.ObjectMeta{Name: "bad-max-" + tc.name, Namespace: defaultNamespace},
					Spec:       workloadsv1.WorkloadClassSpec{DisruptionPolicy: workloadsv1.DisruptionPolicy{MaxUnavailable: &v}},
				}
				Expect(k8sClient.Create(ctx, wcMax)).To(MatchError(ContainSubstring("maxUnavailable must be a non-negative integer or a percentage string")))

				wcMin := &workloadsv1.WorkloadClass{
					ObjectMeta: metav1.ObjectMeta{Name: "bad-min-" + tc.name, Namespace: defaultNamespace},
					Spec:       workloadsv1.WorkloadClassSpec{DisruptionPolicy: workloadsv1.DisruptionPolicy{MinAvailable: &v}},
				}
				Expect(k8sClient.Create(ctx, wcMin)).To(MatchError(ContainSubstring("minAvailable must be a non-negative integer or a percentage string")))
			}
		})
	})
})

type staleCacheClient struct {
	client.Client
	stale []client.Object
}

func (c *staleCacheClient) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	for _, s := range c.stale {
		if reflect.TypeOf(s) == reflect.TypeOf(obj) && client.ObjectKeyFromObject(s) == key {
			reflect.ValueOf(obj).Elem().Set(reflect.ValueOf(s.DeepCopyObject()).Elem())
			return nil
		}
	}
	return c.Client.Get(ctx, key, obj, opts...)
}

type countingReader struct {
	client.Reader
	gets int
}

func (r *countingReader) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	r.gets++
	return r.Reader.Get(ctx, key, obj, opts...)
}

func TestOverdue(t *testing.T) {
	now := time.Now().UTC()

	testCases := []struct {
		name string
		wc   *workloadsv1.WorkloadClass
		want bool
	}{
		{
			name: "wc_nil",
			wc:   nil,
			want: false,
		},
		{
			name: "max_non_disruption_days_unset_and_last_disruption_nil",
			wc: &workloadsv1.WorkloadClass{
				ObjectMeta: metav1.ObjectMeta{CreationTimestamp: metav1.Time{Time: now.AddDate(-1, 0, 0)}},
			},
			want: false,
		},
		{
			name: "max_non_disruption_days_unset_with_old_last_disruption",
			wc: &workloadsv1.WorkloadClass{
				Status: workloadsv1.WorkloadClassStatus{
					LastDisruptionTime: &metav1.Time{Time: now.AddDate(-1, 0, 0)},
				},
			},
			want: false,
		},
		{
			name: "last_disruption_nil_created_recently_not_overdue",
			wc: &workloadsv1.WorkloadClass{
				ObjectMeta: metav1.ObjectMeta{CreationTimestamp: metav1.Time{Time: now.AddDate(0, 0, -5)}},
				Spec: workloadsv1.WorkloadClassSpec{
					DisruptionPolicy: workloadsv1.DisruptionPolicy{MaxNonDisruptionDurationDays: 10},
				},
			},
			want: false,
		},
		{
			name: "last_disruption_nil_created_before_max_duration_overdue",
			wc: &workloadsv1.WorkloadClass{
				ObjectMeta: metav1.ObjectMeta{CreationTimestamp: metav1.Time{Time: now.AddDate(0, 0, -15)}},
				Spec: workloadsv1.WorkloadClassSpec{
					DisruptionPolicy: workloadsv1.DisruptionPolicy{MaxNonDisruptionDurationDays: 10},
				},
			},
			want: true,
		},
		{
			name: "diff_greater_than_max_duration",
			wc: &workloadsv1.WorkloadClass{
				Spec: workloadsv1.WorkloadClassSpec{
					DisruptionPolicy: workloadsv1.DisruptionPolicy{MaxNonDisruptionDurationDays: 10},
				},
				Status: workloadsv1.WorkloadClassStatus{
					LastDisruptionTime: &metav1.Time{Time: now.AddDate(0, -1, 0)},
				},
			},
			want: true,
		},
		{
			name: "diff_less_than_max_duration",
			wc: &workloadsv1.WorkloadClass{
				Spec: workloadsv1.WorkloadClassSpec{
					DisruptionPolicy: workloadsv1.DisruptionPolicy{MaxNonDisruptionDurationDays: 10},
				},
				Status: workloadsv1.WorkloadClassStatus{
					LastDisruptionTime: &metav1.Time{Time: now.AddDate(0, 0, -5)},
				},
			},
			want: false,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			if got := overdue(tc.wc, now); got != tc.want {
				t.Errorf("overdue() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestCalculateReadiness_UnsetMaxNonDisruptionDurationRespectsWindow(t *testing.T) {
	scheme := newTestScheme(t)
	notToday := time.Now().UTC().AddDate(0, 0, 2).Weekday().String()
	wc := &workloadsv1.WorkloadClass{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "no-max-duration",
			Namespace:         "default",
			CreationTimestamp: metav1.Time{Time: time.Now().UTC().AddDate(-1, 0, 0)},
		},
		Spec: workloadsv1.WorkloadClassSpec{
			DisruptionPolicy: workloadsv1.DisruptionPolicy{
				AllowedDisruptionWindows: []workloadsv1.DisruptionWindow{
					{Name: "other-day", DaysOfWeek: []string{notToday}, StartTime: "00:00", EndTime: "23:59", TimeZone: "UTC"},
				},
				// MaxNonDisruptionDurationDays intentionally unset (0).
			},
		},
	}

	r := &WorkloadClassReconciler{
		Client: fake.NewClientBuilder().WithScheme(scheme).WithObjects(wc).Build(),
		Scheme: scheme,
	}

	readiness, _, err := r.calculateReadiness(context.Background(), wc)
	if err != nil {
		t.Fatalf("calculateReadiness() unexpected error: %v", err)
	}
	if readiness != workloadsv1.ReadinessNotReady {
		t.Errorf("calculateReadiness() = %v, want %v when maxNonDisruptionDurationDays is unset outside window", readiness, workloadsv1.ReadinessNotReady)
	}
}

func TestTimeUntilOverdue(t *testing.T) {
	now := time.Date(2026, 11, 18, 12, 0, 0, 0, time.UTC)

	if isOverdue, rem := timeUntilOverdue(nil, now); isOverdue || rem != 0 {
		t.Errorf("timeUntilOverdue(nil) = (%v, %v), want (false, 0)", isOverdue, rem)
	}

	wcUnset := &workloadsv1.WorkloadClass{
		ObjectMeta: metav1.ObjectMeta{CreationTimestamp: metav1.Time{Time: now.AddDate(-1, 0, 0)}},
		Status: workloadsv1.WorkloadClassStatus{
			LastDisruptionTime: &metav1.Time{Time: now.AddDate(-1, 0, 0)},
		},
	}
	if isOverdue, rem := timeUntilOverdue(wcUnset, now); isOverdue || rem != 0 {
		t.Errorf("timeUntilOverdue(unset) = (%v, %v), want (false, 0)", isOverdue, rem)
	}

	wcWithin := &workloadsv1.WorkloadClass{
		ObjectMeta: metav1.ObjectMeta{CreationTimestamp: metav1.Time{Time: now.Add(-48 * time.Hour)}},
		Spec: workloadsv1.WorkloadClassSpec{
			DisruptionPolicy: workloadsv1.DisruptionPolicy{MaxNonDisruptionDurationDays: 3},
		},
	}
	if isOverdue, rem := timeUntilOverdue(wcWithin, now); isOverdue || rem != 24*time.Hour {
		t.Errorf("timeUntilOverdue(within) = (%v, %v), want (false, 24h)", isOverdue, rem)
	}

	wcPast := &workloadsv1.WorkloadClass{
		ObjectMeta: metav1.ObjectMeta{CreationTimestamp: metav1.Time{Time: now.Add(-48 * time.Hour)}},
		Spec: workloadsv1.WorkloadClassSpec{
			DisruptionPolicy: workloadsv1.DisruptionPolicy{MaxNonDisruptionDurationDays: 1},
		},
	}
	if isOverdue, rem := timeUntilOverdue(wcPast, now); !isOverdue || rem != 0 {
		t.Errorf("timeUntilOverdue(past) = (%v, %v), want (true, 0)", isOverdue, rem)
	}

	wcBoundary := &workloadsv1.WorkloadClass{
		ObjectMeta: metav1.ObjectMeta{CreationTimestamp: metav1.Time{Time: now.Add(-24 * time.Hour)}},
		Spec: workloadsv1.WorkloadClassSpec{
			DisruptionPolicy: workloadsv1.DisruptionPolicy{MaxNonDisruptionDurationDays: 1},
		},
	}
	if isOverdue, rem := timeUntilOverdue(wcBoundary, now); !isOverdue || rem != 0 {
		t.Errorf("timeUntilOverdue(boundary) = (%v, %v), want (true, 0)", isOverdue, rem)
	}
}

func TestGracePeriodPassed(t *testing.T) {
	now := time.Now()
	wc := &workloadsv1.WorkloadClass{
		Spec: workloadsv1.WorkloadClassSpec{
			DisruptionPolicy: workloadsv1.DisruptionPolicy{},
		},
	}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{},
	}

	testCases := []struct {
		name         string
		desc         string
		grace        int32
		delTimestamp *metav1.Time
		wantPassed   bool
		wantDuration time.Duration
	}{
		{
			name:         "del_timestamp_not_set",
			desc:         "Pod's DeletionTimestamp is nil, expect true and duration = 0",
			grace:        5,
			wantPassed:   true,
			wantDuration: time.Duration(0) * time.Second,
		},
		{
			name:         "grace_period_not_passed",
			desc:         "Grace period has not passed, expect false and positive diff",
			grace:        30,
			delTimestamp: &metav1.Time{Time: now},
			wantPassed:   false,
			wantDuration: time.Duration(30) * time.Second,
		},
		{
			name:         "grace_period_passed",
			desc:         "Grace period has passed, expect true and negative diff",
			grace:        86400, // 1 day, for simplicity of testing
			delTimestamp: &metav1.Time{Time: now.AddDate(0, 0, -2)},
			wantPassed:   true,
			wantDuration: time.Duration(-86400) * time.Second,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			wc.Spec.DisruptionPolicy.GraceTerminationDurationSeconds = tc.grace
			pod.DeletionTimestamp = tc.delTimestamp
			gotPassed, gotDuration := gracePeriodPassed(wc, pod, now)

			if gotPassed != tc.wantPassed {
				t.Errorf("gracePeriodPassed() returned an unexpected result, got passed: %v, want passed: %v", gotPassed, tc.wantPassed)
			}

			if gotDuration != tc.wantDuration {
				t.Errorf("gracePeriodPassed() returned an unexpected result, got duration: %v, want duration: %v", gotDuration, tc.wantDuration)
			}
		})
	}
}

func TestEvaluatePodGracePeriod(t *testing.T) {
	wc := &workloadsv1.WorkloadClass{
		Spec: workloadsv1.WorkloadClassSpec{
			DisruptionPolicy: workloadsv1.DisruptionPolicy{},
		},
	}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			DeletionTimestamp: &metav1.Time{},
		},
	}
	now := time.Now()

	testCases := []struct {
		name                     string
		desc                     string
		initialGracePeriodPassed bool
		initialDuration          time.Duration
		deletionTimestamp        time.Time
		wcGraceDuration          int32
		wantGracePeriodPassed    bool
		wantDuration             time.Duration
	}{
		{
			name:                     "grace_passed_want_true_0",
			desc:                     "Pod grace period passed, expect true, 0",
			initialGracePeriodPassed: true,
			initialDuration:          time.Duration(0),
			deletionTimestamp:        now.AddDate(0, 0, -1),
			wcGraceDuration:          3600,
			wantGracePeriodPassed:    true,
			wantDuration:             time.Duration(0) * time.Second,
		},
		{
			name:                     "grace_not_passed_want_false_N",
			desc:                     "Pod grace period not passed, expect false, N",
			initialGracePeriodPassed: true,
			initialDuration:          time.Duration(0),
			deletionTimestamp:        now.AddDate(0, 0, -1),
			wcGraceDuration:          90000,
			wantGracePeriodPassed:    false,
			wantDuration:             time.Duration(3600) * time.Second,
		},
		{
			name:                     "initial_values_false_N_grace_not_passed",
			desc:                     "Initial gpp is false, Pod grace period passed, expect 0, N",
			initialGracePeriodPassed: false,
			initialDuration:          time.Duration(30) * time.Second,
			deletionTimestamp:        now.AddDate(0, 0, -1),
			wcGraceDuration:          3600,
			wantGracePeriodPassed:    false,
			wantDuration:             time.Duration(30) * time.Second,
		},
		{
			name:                     "grace_not_passed_new_greater_duration",
			desc:                     "Initial gpp is false, initial duration is N, Pod grace period not passed, time until grace period M > N, expect false, M",
			initialGracePeriodPassed: false,
			initialDuration:          time.Duration(30) * time.Second,
			deletionTimestamp:        now.AddDate(0, 0, -1),
			wcGraceDuration:          90000,
			wantGracePeriodPassed:    false,
			wantDuration:             time.Duration(3600) * time.Second,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			pod.DeletionTimestamp.Time = tc.deletionTimestamp
			wc.Spec.DisruptionPolicy.GraceTerminationDurationSeconds = tc.wcGraceDuration

			gotGracePeriodPassed, gotDuration := evaluatePodGracePeriod(wc, pod, now, tc.initialGracePeriodPassed, tc.initialDuration)

			if gotGracePeriodPassed != tc.wantGracePeriodPassed {
				t.Errorf("evaluatePodGracePeriod() returned an unexpected result, got: %v, want: %v", gotGracePeriodPassed, tc.wantGracePeriodPassed)
			}

			if gotDuration != tc.wantDuration {
				t.Errorf("evaluatePodGracePeriod() returned an unexpected duration, got: %v, want: %v", gotDuration, tc.wantDuration)
			}
		})
	}
}

func newTestScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	scheme := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{corev1.AddToScheme, policyv1.AddToScheme, workloadsv1.AddToScheme} {
		if err := add(scheme); err != nil {
			t.Fatalf("failed to build scheme: %v", err)
		}
	}
	return scheme
}

// newTestWC returns a WorkloadClass in the "default" namespace. A nil selector leaves PodSelector unset.
func newTestWC(name string, selector map[string]string, created metav1.Time, readiness workloadsv1.MaintenanceReadiness, valid bool) *workloadsv1.WorkloadClass {
	wc := &workloadsv1.WorkloadClass{
		ObjectMeta: metav1.ObjectMeta{
			Name:              name,
			Namespace:         "default",
			UID:               types.UID("uid-" + name), // Required for owner references
			CreationTimestamp: created,
		},
		Status: workloadsv1.WorkloadClassStatus{MaintenanceReadiness: readiness},
	}
	if selector != nil {
		wc.Spec.PodSelector = &metav1.LabelSelector{MatchLabels: selector}
	}
	reason := workloadsv1.ReasonValidationPassed
	status := metav1.ConditionTrue
	if !valid {
		reason, status = workloadsv1.ReasonValidationFailed, metav1.ConditionFalse
	}
	wc.Status.Conditions = []metav1.Condition{{Type: workloadsv1.ConditionTypeValidated, Status: status, Reason: reason}}
	return wc
}

func newTestPod(name string, podLabels map[string]string) *corev1.Pod {
	return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name:      name,
		Namespace: "default",
		UID:       types.UID("uid-" + name),
		Labels:    podLabels,
	}}
}

// newOwnedPDB returns a Per-Pod PDB for the Pod, controlled by the WorkloadClass.
func newOwnedPDB(wc *workloadsv1.WorkloadClass, pod *corev1.Pod, maxUnavailable intstr.IntOrString) *policyv1.PodDisruptionBudget {
	isController := true
	return &policyv1.PodDisruptionBudget{
		ObjectMeta: metav1.ObjectMeta{
			Name:      utils.PDBName(pod.Name),
			Namespace: pod.Namespace,
			Labels:    map[string]string{utils.PodUIDLabel: string(pod.UID)},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: workloadsv1.GroupVersion.String(),
				Kind:       "WorkloadClass",
				Name:       wc.Name,
				UID:        wc.UID,
				Controller: &isController,
			}},
		},
		Spec: policyv1.PodDisruptionBudgetSpec{
			MaxUnavailable: &maxUnavailable,
			Selector:       &metav1.LabelSelector{MatchLabels: map[string]string{utils.PodUIDLabel: string(pod.UID)}},
		},
	}
}

func validCondition() metav1.Condition {
	return metav1.Condition{Type: workloadsv1.ConditionTypeValidated, Status: metav1.ConditionTrue, Reason: workloadsv1.ReasonValidationPassed}
}

func invalidCondition() metav1.Condition {
	return metav1.Condition{Type: workloadsv1.ConditionTypeValidated, Status: metav1.ConditionFalse, Reason: workloadsv1.ReasonValidationFailed}
}

func TestReconcilePDBs(t *testing.T) {
	now := metav1.Now()
	older := metav1.NewTime(now.Add(-time.Hour))
	closed := intstr.FromInt32(0)
	open := intstr.FromString("100%")
	webLabels := map[string]string{"app": "web"}
	subject := workloadsv1.Subject{Kind: "ServiceAccount", Name: "cluster-autoscaler", Namespace: "kube-system"}

	ns := func(enforcedClass string) *corev1.Namespace {
		n := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "default"}}
		if enforcedClass != "" {
			n.Labels = map[string]string{workloadsv1.EnforcedClassLabel: enforcedClass}
		}
		return n
	}

	type wantPDB struct {
		owner          string // WorkloadClass name of the controller owner reference
		maxUnavailable string
		leaseOwner     string // expected workloads.gke.io/bypass-owner, if any
		// leftForAdoption means the reconciled WorkloadClass still owns the PDB but no longer governs the Pod,
		// and leaves the PDB for the governing WorkloadClass to adopt.
		leftForAdoption bool
	}

	testCases := []struct {
		name        string
		wc          *workloadsv1.WorkloadClass
		condition   metav1.Condition
		objects     []client.Object
		leases      []utils.PendingLease
		wantErr     bool
		wantPDBs    map[string]*wantPDB // PDB name -> expected PDB, or nil if it must not exist
		wantRequeue time.Duration       // approximate expected requeue; 0 means none
	}{
		{
			name:      "creates_per_pod_pdbs_for_governed_pods_only",
			wc:        newTestWC("web", webLabels, now, workloadsv1.ReadinessNotReady, true),
			condition: validCondition(),
			objects: []client.Object{
				ns(""),
				newTestPod("web-1", webLabels),
				newTestPod("web-2", webLabels),
				newTestPod("other", map[string]string{"app": "other"}),
			},
			wantPDBs: map[string]*wantPDB{
				"workload-web-1": {owner: "web", maxUnavailable: "0"},
				"workload-web-2": {owner: "web", maxUnavailable: "0"},
				"workload-other": nil,
			},
		},
		{
			name:      "ready_workload_class_opens_pdbs",
			wc:        newTestWC("web", webLabels, now, workloadsv1.ReadinessReady, true),
			condition: validCondition(),
			objects:   []client.Object{ns(""), newTestPod("web-1", webLabels)},
			wantPDBs:  map[string]*wantPDB{"workload-web-1": {owner: "web", maxUnavailable: "100%"}},
		},
		{
			name:      "skips_pod_covered_by_user_pdb_and_deletes_its_existing_pdb",
			wc:        newTestWC("web", webLabels, now, workloadsv1.ReadinessNotReady, true),
			condition: validCondition(),
			objects: func() []client.Object {
				wc := newTestWC("web", webLabels, now, workloadsv1.ReadinessNotReady, true)
				covered := newTestPod("web-1", map[string]string{"app": "web", "tier": "frontend"})
				userPDB := &policyv1.PodDisruptionBudget{
					ObjectMeta: metav1.ObjectMeta{Name: "user-frontend", Namespace: "default"},
					Spec:       policyv1.PodDisruptionBudgetSpec{Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"tier": "frontend"}}},
				}
				return []client.Object{ns(""), covered, newTestPod("web-2", webLabels), userPDB, newOwnedPDB(wc, covered, closed)}
			}(),
			wantPDBs: map[string]*wantPDB{
				"workload-web-1": nil,
				"workload-web-2": {owner: "web", maxUnavailable: "0"},
			},
		},
		{
			name:      "deletes_pdb_of_deleted_pod",
			wc:        newTestWC("web", webLabels, now, workloadsv1.ReadinessNotReady, true),
			condition: validCondition(),
			objects: []client.Object{
				ns(""),
				newOwnedPDB(newTestWC("web", webLabels, now, workloadsv1.ReadinessNotReady, true), newTestPod("gone", webLabels), closed),
			},
			wantPDBs: map[string]*wantPDB{"workload-gone": nil},
		},
		{
			name:      "invalid_workload_class_opens_owned_pdbs_without_creating_new_ones",
			wc:        newTestWC("web", webLabels, now, workloadsv1.ReadinessNotReady, false),
			condition: invalidCondition(),
			objects: []client.Object{
				ns(""),
				newTestPod("web-1", webLabels),
				newTestPod("web-2", webLabels),
				newOwnedPDB(newTestWC("web", webLabels, now, workloadsv1.ReadinessNotReady, false), newTestPod("web-1", webLabels), closed),
			},
			wantPDBs: map[string]*wantPDB{
				"workload-web-1": {owner: "web", maxUnavailable: "100%"},
				"workload-web-2": nil,
			},
		},
		{
			name:      "shadowed_by_namespace_default_leaves_pdb_for_default_to_adopt",
			wc:        newTestWC("web", webLabels, now, workloadsv1.ReadinessNotReady, true),
			condition: validCondition(),
			objects: []client.Object{
				ns("ns-default"),
				newTestWC("ns-default", nil, now, workloadsv1.ReadinessReady, true),
				newTestPod("web-1", webLabels),
				newOwnedPDB(newTestWC("web", webLabels, now, workloadsv1.ReadinessNotReady, true), newTestPod("web-1", webLabels), closed),
			},
			wantPDBs: map[string]*wantPDB{"workload-web-1": {owner: "web", maxUnavailable: "0", leftForAdoption: true}},
		},
		{
			name:      "namespace_default_governs_all_pods_and_adopts_existing_pdbs",
			wc:        newTestWC("ns-default", nil, now, workloadsv1.ReadinessReady, true),
			condition: validCondition(),
			objects: []client.Object{
				ns("ns-default"),
				newTestWC("web", webLabels, now, workloadsv1.ReadinessNotReady, true),
				newTestPod("web-1", webLabels),
				newTestPod("other", map[string]string{"app": "other"}),
				newOwnedPDB(newTestWC("web", webLabels, now, workloadsv1.ReadinessNotReady, true), newTestPod("web-1", webLabels), closed),
			},
			wantPDBs: map[string]*wantPDB{
				"workload-web-1": {owner: "ns-default", maxUnavailable: "100%"},
				"workload-other": {owner: "ns-default", maxUnavailable: "100%"},
			},
		},
		{
			name:      "more_specific_workload_class_adopts_pdb",
			wc:        newTestWC("web-frontend", map[string]string{"app": "web", "tier": "frontend"}, now, workloadsv1.ReadinessReady, true),
			condition: validCondition(),
			objects: []client.Object{
				ns(""),
				newTestWC("web", webLabels, older, workloadsv1.ReadinessNotReady, true),
				newTestPod("web-1", map[string]string{"app": "web", "tier": "frontend"}),
				newOwnedPDB(newTestWC("web", webLabels, older, workloadsv1.ReadinessNotReady, true),
					newTestPod("web-1", map[string]string{"app": "web", "tier": "frontend"}), closed),
			},
			wantPDBs: map[string]*wantPDB{"workload-web-1": {owner: "web-frontend", maxUnavailable: "100%"}},
		},
		{
			name:      "less_specific_workload_class_deletes_nothing_it_does_not_govern",
			wc:        newTestWC("web", webLabels, older, workloadsv1.ReadinessNotReady, true),
			condition: validCondition(),
			objects: []client.Object{
				ns(""),
				newTestWC("web-frontend", map[string]string{"app": "web", "tier": "frontend"}, now, workloadsv1.ReadinessReady, true),
				newTestPod("web-1", map[string]string{"app": "web", "tier": "frontend"}),
				newOwnedPDB(newTestWC("web-frontend", map[string]string{"app": "web", "tier": "frontend"}, now, workloadsv1.ReadinessReady, true),
					newTestPod("web-1", map[string]string{"app": "web", "tier": "frontend"}), open),
			},
			wantPDBs: map[string]*wantPDB{"workload-web-1": {owner: "web-frontend", maxUnavailable: "100%"}},
		},
		{
			name:      "applies_pending_lease_to_requested_pod_only",
			wc:        newTestWC("web", webLabels, now, workloadsv1.ReadinessNotReady, true),
			condition: validCondition(),
			objects:   []client.Object{ns(""), newTestPod("web-1", webLabels), newTestPod("web-2", webLabels)},
			leases:    []utils.PendingLease{{PodName: "web-1", PodUID: "uid-web-1", Subject: subject}},
			wantPDBs: map[string]*wantPDB{
				"workload-web-1": {owner: "web", maxUnavailable: "100%", leaseOwner: utils.BypassOwnerValue(subject)},
				"workload-web-2": {owner: "web", maxUnavailable: "0"},
			},
			wantRequeue: utils.DefaultLeaseDuration,
		},
		{
			name:      "discards_lease_for_previous_pod_instance",
			wc:        newTestWC("web", webLabels, now, workloadsv1.ReadinessNotReady, true),
			condition: validCondition(),
			objects:   []client.Object{ns(""), newTestPod("web-1", webLabels)},
			leases:    []utils.PendingLease{{PodName: "web-1", PodUID: "old-uid", Subject: subject}},
			wantPDBs:  map[string]*wantPDB{"workload-web-1": {owner: "web", maxUnavailable: "0"}},
		},
		{
			name:      "preserves_active_lease",
			wc:        newTestWC("web", webLabels, now, workloadsv1.ReadinessNotReady, true),
			condition: validCondition(),
			objects: func() []client.Object {
				wc := newTestWC("web", webLabels, now, workloadsv1.ReadinessNotReady, true)
				pod := newTestPod("web-1", webLabels)
				leased := newOwnedPDB(wc, pod, open)
				leased.Annotations = map[string]string{
					utils.BypassOwner:      "user-a",
					utils.BypassExpiration: time.Now().Add(time.Minute).Format(utils.ExpirationFormat),
				}
				return []client.Object{ns(""), pod, leased}
			}(),
			wantPDBs:    map[string]*wantPDB{"workload-web-1": {owner: "web", maxUnavailable: "100%", leaseOwner: "user-a"}},
			wantRequeue: time.Minute,
		},
		{
			name:      "discards_lease_request_when_another_subject_holds_lease",
			wc:        newTestWC("web", webLabels, now, workloadsv1.ReadinessNotReady, true),
			condition: validCondition(),
			objects: func() []client.Object {
				wc := newTestWC("web", webLabels, now, workloadsv1.ReadinessNotReady, true)
				pod := newTestPod("web-1", webLabels)
				leased := newOwnedPDB(wc, pod, open)
				leased.Annotations = map[string]string{
					utils.BypassOwner:      "user-a",
					utils.BypassExpiration: time.Now().Add(time.Minute).Format(utils.ExpirationFormat),
				}
				return []client.Object{ns(""), pod, leased}
			}(),
			leases:      []utils.PendingLease{{PodName: "web-1", PodUID: "uid-web-1", Subject: subject}},
			wantPDBs:    map[string]*wantPDB{"workload-web-1": {owner: "web", maxUnavailable: "100%", leaseOwner: "user-a"}},
			wantRequeue: time.Minute,
		},
		{
			name:      "expired_lease_is_cleared",
			wc:        newTestWC("web", webLabels, now, workloadsv1.ReadinessNotReady, true),
			condition: validCondition(),
			objects: func() []client.Object {
				wc := newTestWC("web", webLabels, now, workloadsv1.ReadinessNotReady, true)
				pod := newTestPod("web-1", webLabels)
				leased := newOwnedPDB(wc, pod, open)
				leased.Annotations = map[string]string{
					utils.BypassOwner:      "user-a",
					utils.BypassExpiration: time.Now().Add(-time.Minute).Format(utils.ExpirationFormat),
				}
				return []client.Object{ns(""), pod, leased}
			}(),
			wantPDBs: map[string]*wantPDB{"workload-web-1": {owner: "web", maxUnavailable: "0"}},
		},
		{
			name:      "refuses_to_modify_user_pdb_with_the_same_name",
			wc:        newTestWC("web", webLabels, now, workloadsv1.ReadinessNotReady, true),
			condition: validCondition(),
			objects: []client.Object{
				ns(""),
				newTestPod("web-1", webLabels),
				&policyv1.PodDisruptionBudget{
					ObjectMeta: metav1.ObjectMeta{Name: "workload-web-1", Namespace: "default"},
					Spec:       policyv1.PodDisruptionBudgetSpec{Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "unrelated"}}},
				},
			},
			leases:   []utils.PendingLease{{PodName: "web-1", PodUID: "uid-web-1", Subject: subject}},
			wantErr:  true,
			wantPDBs: map[string]*wantPDB{"workload-web-1": {owner: ""}},
		},
		{
			name: "deleting_workload_class_is_skipped",
			wc: func() *workloadsv1.WorkloadClass {
				wc := newTestWC("web", webLabels, now, workloadsv1.ReadinessNotReady, true)
				wc.DeletionTimestamp = &now
				return wc
			}(),
			condition: validCondition(),
			objects:   []client.Object{ns(""), newTestPod("web-1", webLabels)},
			wantPDBs:  map[string]*wantPDB{"workload-web-1": nil},
		},
		{
			name:      "skips_terminal_pods_and_deletes_their_existing_pdbs",
			wc:        newTestWC("web", webLabels, now, workloadsv1.ReadinessNotReady, true),
			condition: validCondition(),
			objects: func() []client.Object {
				wc := newTestWC("web", webLabels, now, workloadsv1.ReadinessNotReady, true)
				succeeded := newTestPod("job-succeeded", webLabels)
				succeeded.Status.Phase = corev1.PodSucceeded
				failed := newTestPod("job-failed", webLabels)
				failed.Status.Phase = corev1.PodFailed
				return []client.Object{
					ns(""),
					succeeded,
					failed,
					newTestPod("web-active", webLabels),
					newOwnedPDB(wc, succeeded, closed),
					newOwnedPDB(wc, failed, closed),
				}
			}(),
			wantPDBs: map[string]*wantPDB{
				"workload-job-succeeded": nil,
				"workload-job-failed":    nil,
				"workload-web-active":    {owner: "web", maxUnavailable: "0"},
			},
		},
		{
			name:      "reconciles_and_retains_truncated_pdb_for_long_pod_name",
			wc:        newTestWC("web", webLabels, now, workloadsv1.ReadinessNotReady, true),
			condition: validCondition(),
			objects: func() []client.Object {
				wc := newTestWC("web", webLabels, now, workloadsv1.ReadinessNotReady, true)
				longPod := newTestPod(strings.Repeat("a", 250), webLabels)
				return []client.Object{ns(""), longPod, newOwnedPDB(wc, longPod, open)}
			}(),
			wantPDBs: map[string]*wantPDB{
				utils.PDBName(strings.Repeat("a", 250)): {owner: "web", maxUnavailable: "0"},
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			scheme := newTestScheme(t)
			wcForClient := tc.wc.DeepCopy()
			wcForClient.DeletionTimestamp = nil // The fake client rejects objects with a DeletionTimestamp and no finalizers.
			c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(append(tc.objects, wcForClient)...).Build()
			tracker := utils.NewPendingLeaseTracker(16)
			r := &WorkloadClassReconciler{Client: c, Scheme: scheme, LeaseTracker: tracker}

			requeue, err := r.reconcilePDBs(t.Context(), tc.wc, tc.condition, true, tc.leases)
			if (err != nil) != tc.wantErr {
				t.Fatalf("reconcilePDBs() error = %v, wantErr %v", err, tc.wantErr)
			}
			if tc.wantErr && len(tc.leases) > 0 {
				if drained := tracker.Drain(client.ObjectKeyFromObject(tc.wc)); !reflect.DeepEqual(drained, tc.leases) {
					t.Errorf("failed reconcilePDBs() should re-enqueue unapplied leases: got %v, want %v", drained, tc.leases)
				}
			}

			if tc.wantRequeue == 0 && requeue != 0 {
				t.Errorf("reconcilePDBs() requeue = %v, want 0", requeue)
			}
			if tc.wantRequeue != 0 && (requeue <= 0 || requeue > tc.wantRequeue) {
				t.Errorf("reconcilePDBs() requeue = %v, want in (0, %v]", requeue, tc.wantRequeue)
			}

			for name, want := range tc.wantPDBs {
				pdb := &policyv1.PodDisruptionBudget{}
				err := c.Get(t.Context(), client.ObjectKey{Name: name, Namespace: "default"}, pdb)
				if want == nil {
					if !errors.IsNotFound(err) {
						t.Errorf("PDB %s: expected it to not exist, got err=%v", name, err)
					}
					continue
				}
				if err != nil {
					t.Fatalf("PDB %s: expected it to exist, got err=%v", name, err)
				}

				owner := metav1.GetControllerOf(pdb)
				if want.owner == "" {
					if owner != nil {
						t.Errorf("PDB %s: expected no controller, got %s", name, owner.Name)
					}
					continue
				}
				if owner == nil || owner.Name != want.owner {
					t.Errorf("PDB %s: controller = %v, want %s", name, owner, want.owner)
				}
				if got := pdb.Spec.MaxUnavailable.String(); got != want.maxUnavailable {
					t.Errorf("PDB %s: maxUnavailable = %s, want %s", name, got, want.maxUnavailable)
				}
				if got := pdb.Annotations[utils.BypassOwner]; got != want.leaseOwner {
					t.Errorf("PDB %s: %s = %q, want %q", name, utils.BypassOwner, got, want.leaseOwner)
				}

				// The PDB must select exactly its Pod, and the Pod must carry the matching label.
				pod, err := r.getPodForPDB(t.Context(), "default", pdb)
				if err != nil || pod == nil {
					t.Fatalf("getPodForPDB(%s): pod=%v, err=%v", name, pod, err)
				}
				wantSelector := &metav1.LabelSelector{MatchLabels: map[string]string{utils.PodUIDLabel: string(pod.UID)}}
				if !reflect.DeepEqual(pdb.Spec.Selector, wantSelector) {
					t.Errorf("PDB %s: selector = %v, want %v", name, pdb.Spec.Selector, wantSelector)
				}
				// Only a valid WorkloadClass labels the Pods it governs.
				governs := want.owner == tc.wc.Name && !want.leftForAdoption && tc.condition.Reason == workloadsv1.ReasonValidationPassed
				if governs && pod.Labels[utils.PodUIDLabel] != string(pod.UID) {
					t.Errorf("Pod %s: %s label = %q, want %q", pod.Name, utils.PodUIDLabel, pod.Labels[utils.PodUIDLabel], pod.UID)
				}
			}
		})
	}
}

func TestPodPredicate(t *testing.T) {
	pod := newTestPod("web-1", map[string]string{"app": "web"})
	labeled := pod.DeepCopy()
	labeled.Labels[utils.PodUIDLabel] = string(pod.UID)
	relabeled := labeled.DeepCopy()
	relabeled.Labels["app"] = "other"
	terminating := labeled.DeepCopy()
	terminating.DeletionTimestamp = &metav1.Time{Time: time.Now()}
	statusOnly := labeled.DeepCopy()
	statusOnly.Status.Phase = corev1.PodRunning
	succeeded := statusOnly.DeepCopy()
	succeeded.Status.Phase = corev1.PodSucceeded
	failed := statusOnly.DeepCopy()
	failed.Status.Phase = corev1.PodFailed

	testCases := []struct {
		name     string
		old, new *corev1.Pod
		want     bool
	}{
		{name: "pod_uid_label_added_by_controller_is_ignored", old: pod, new: labeled, want: false},
		{name: "status_only_change_is_ignored", old: labeled, new: statusOnly, want: false},
		{name: "label_change_triggers", old: labeled, new: relabeled, want: true},
		{name: "terminating_triggers", old: labeled, new: terminating, want: true},
		{name: "succeeded_phase_triggers", old: statusOnly, new: succeeded, want: true},
		{name: "failed_phase_triggers", old: statusOnly, new: failed, want: true},
		{name: "pod_uid_label_removed_triggers", old: labeled, new: pod, want: true},
	}

	p := podPredicate()
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			if got := p.Update(event.UpdateEvent{ObjectOld: tc.old, ObjectNew: tc.new}); got != tc.want {
				t.Errorf("podPredicate().Update() = %v, want %v", got, tc.want)
			}
		})
	}
	if !p.Create(event.CreateEvent{Object: pod}) || !p.Delete(event.DeleteEvent{Object: pod}) {
		t.Error("podPredicate() should pass Create and Delete events")
	}
}

func TestCalculateReadinessBestMatchAndTerminalPods(t *testing.T) {
	now := metav1.Now()
	oldPodTime := metav1.NewTime(now.Add(-10 * 24 * time.Hour))
	youngPodTime := metav1.NewTime(now.Add(-1 * time.Hour))
	today := time.Now().UTC().Weekday().String()

	generalWC := &workloadsv1.WorkloadClass{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "wc-general",
			Namespace:         "default",
			CreationTimestamp: oldPodTime,
		},
		Spec: workloadsv1.WorkloadClassSpec{
			PodSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "web"}},
			DisruptionPolicy: workloadsv1.DisruptionPolicy{
				MaxNonDisruptionDurationDays: 30,
				MinInitialRunDurationDays:    7,
				AllowedDisruptionWindows: []workloadsv1.DisruptionWindow{
					{Name: "Today", DaysOfWeek: []string{today}, TimeZone: "UTC", StartTime: "00:00", EndTime: "23:59"},
				},
			},
		},
	}
	canaryWC := &workloadsv1.WorkloadClass{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "wc-canary",
			Namespace:         "default",
			CreationTimestamp: oldPodTime,
		},
		Spec: workloadsv1.WorkloadClassSpec{
			PodSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "web", "track": "canary"}},
			DisruptionPolicy: workloadsv1.DisruptionPolicy{
				MaxNonDisruptionDurationDays: 30,
				MinInitialRunDurationDays:    0,
			},
		},
	}

	stablePod := newTestPod("web-stable", map[string]string{"app": "web"})
	stablePod.CreationTimestamp = oldPodTime

	youngCanaryPod := newTestPod("web-canary", map[string]string{"app": "web", "track": "canary"})
	youngCanaryPod.CreationTimestamp = youngPodTime

	youngSucceededPod := newTestPod("web-job-done", map[string]string{"app": "web"})
	youngSucceededPod.CreationTimestamp = youngPodTime
	youngSucceededPod.Status.Phase = corev1.PodSucceeded

	scheme := newTestScheme(t)
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "default"}},
		generalWC, canaryWC, stablePod, youngCanaryPod, youngSucceededPod,
	).Build()
	r := &WorkloadClassReconciler{Client: c, Scheme: scheme}

	readiness, _, err := r.calculateReadiness(t.Context(), generalWC)
	if err != nil {
		t.Fatalf("calculateReadiness() unexpected error: %v", err)
	}
	if readiness != workloadsv1.ReadinessReady {
		t.Errorf("calculateReadiness() = %v, want %v (young canary and succeeded Pods should not block generalWC)", readiness, workloadsv1.ReadinessReady)
	}
}

type podListCountingClient struct {
	client.Client
	podLists int
}

func (c *podListCountingClient) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if _, ok := list.(*corev1.PodList); ok {
		c.podLists++
	}
	return c.Client.List(ctx, list, opts...)
}

func TestCalculateReadinessWithPods_ReusesPreloadedPods(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatalf("AddToScheme(corev1) error = %v", err)
	}
	if err := workloadsv1.AddToScheme(scheme); err != nil {
		t.Fatalf("AddToScheme(workloadsv1) error = %v", err)
	}

	now := time.Now().UTC()
	today := now.Weekday().String()
	wc := &workloadsv1.WorkloadClass{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "app-wc",
			Namespace:         "default",
			CreationTimestamp: metav1.NewTime(now.Add(-48 * time.Hour)),
		},
		Spec: workloadsv1.WorkloadClassSpec{
			PodSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "web"}},
			DisruptionPolicy: workloadsv1.DisruptionPolicy{
				MinInitialRunDurationDays: 1,
				AllowedDisruptionWindows: []workloadsv1.DisruptionWindow{
					{Name: "today", DaysOfWeek: []string{today}, StartTime: "00:00", EndTime: "23:59", TimeZone: "UTC"},
				},
			},
		},
	}
	youngPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "web-0",
			Namespace:         "default",
			Labels:            map[string]string{"app": "web"},
			CreationTimestamp: metav1.NewTime(now.Add(-2 * time.Hour)),
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	counter := &podListCountingClient{
		Client: fake.NewClientBuilder().WithScheme(scheme).WithObjects(
			&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "default"}},
			wc, youngPod,
		).Build(),
	}
	r := &WorkloadClassReconciler{Client: counter, Scheme: scheme}

	// Unvalidated condition skips Pod listing and reports hasMatchedPods=false.
	invalidCond := metav1.Condition{Type: workloadsv1.ConditionTypeDisruptionValidated, Status: metav1.ConditionFalse, Reason: workloadsv1.ReasonValidationFailed}
	if _, _, loaded, err := r.nextLastDisruptionTime(t.Context(), wc.DeepCopy(), &invalidCond); err != nil || loaded || counter.podLists != 0 {
		t.Fatalf("unvalidated nextLastDisruptionTime() = (loaded=%v, podLists=%d, err=%v), want (false, 0, nil)", loaded, counter.podLists, err)
	}

	// Validated condition loads matched Pods once; passing them to calculateReadinessWithPods avoids a second list.
	validCond := metav1.Condition{Type: workloadsv1.ConditionTypeDisruptionValidated, Status: metav1.ConditionTrue, Reason: workloadsv1.ReasonValidationPassed}
	wcCopy := wc.DeepCopy()
	_, matched, loaded, err := r.nextLastDisruptionTime(t.Context(), wcCopy, &validCond)
	if err != nil || !loaded || counter.podLists != 1 {
		t.Fatalf("validated nextLastDisruptionTime() = (loaded=%v, podLists=%d, err=%v), want (true, 1, nil)", loaded, counter.podLists, err)
	}
	readiness, _, err := r.calculateReadinessWithPods(t.Context(), wcCopy, matched, loaded)
	if err != nil || readiness != workloadsv1.ReadinessNotReady || counter.podLists != 1 {
		t.Fatalf("calculateReadinessWithPods(preloaded) = (%v, podLists=%d, err=%v), want (NotReady, 1, nil)", readiness, counter.podLists, err)
	}

	// Preloaded empty slice also skips re-listing.
	readiness, _, err = r.calculateReadinessWithPods(t.Context(), wc.DeepCopy(), nil, true)
	if err != nil || readiness != workloadsv1.ReadinessReady || counter.podLists != 1 {
		t.Fatalf("calculateReadinessWithPods(empty preloaded) = (%v, podLists=%d, err=%v), want (Ready, 1, nil)", readiness, counter.podLists, err)
	}

	// When hasMatchedPods=false, calculateReadinessWithPods falls back to listing Pods.
	readiness, _, err = r.calculateReadinessWithPods(t.Context(), wc.DeepCopy(), nil, false)
	if err != nil || readiness != workloadsv1.ReadinessNotReady || counter.podLists != 2 {
		t.Fatalf("calculateReadinessWithPods(not preloaded) = (%v, podLists=%d, err=%v), want (NotReady, 2, nil)", readiness, counter.podLists, err)
	}
}

func TestGetPodForPDBRejectsGroupPDB(t *testing.T) {
	scheme := newTestScheme(t)
	r := &WorkloadClassReconciler{Client: fake.NewClientBuilder().WithScheme(scheme).Build(), Scheme: scheme}
	groupPDB := &policyv1.PodDisruptionBudget{
		ObjectMeta: metav1.ObjectMeta{
			Name: "wcg-wc-train-1", Namespace: "default",
			Labels: map[string]string{utils.PodGroupLabel: "train-1"},
		},
	}
	if _, err := r.getPodForPDB(t.Context(), "default", groupPDB); err == nil {
		t.Fatalf("expected getPodForPDB to reject Group PDB %q", groupPDB.Name)
	}
}

func TestNamespaceEnforcedClassPredicate(t *testing.T) {
	withDefault := func(value string) *corev1.Namespace {
		n := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "default", Labels: map[string]string{"other": "label"}}}
		if value != "" {
			n.Labels[workloadsv1.EnforcedClassLabel] = value
		}
		return n
	}

	p := namespaceEnforcedClassPredicate()
	testCases := []struct {
		name     string
		old, new *corev1.Namespace
		want     bool
	}{
		{name: "default_added", old: withDefault(""), new: withDefault("wc"), want: true},
		{name: "default_changed", old: withDefault("wc"), new: withDefault("other-wc"), want: true},
		{name: "default_removed", old: withDefault("wc"), new: withDefault(""), want: true},
		{name: "unrelated_change", old: withDefault("wc"), new: withDefault("wc"), want: false},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			if got := p.Update(event.UpdateEvent{ObjectOld: tc.old, ObjectNew: tc.new}); got != tc.want {
				t.Errorf("namespaceEnforcedClassPredicate().Update() = %v, want %v", got, tc.want)
			}
		})
	}
	if !p.Create(event.CreateEvent{Object: withDefault("wc")}) || p.Create(event.CreateEvent{Object: withDefault("")}) {
		t.Error("namespaceEnforcedClassPredicate().Create() should pass only Namespaces with an enforced class")
	}
}

func TestFindWorkloadClassesForPod(t *testing.T) {
	now := metav1.Now()
	webLabels := map[string]string{"app": "web"}
	scheme := newTestScheme(t)
	web := newTestWC("web", webLabels, now, workloadsv1.ReadinessNotReady, true)
	previous := newTestWC("previous", map[string]string{"app": "previous"}, now, workloadsv1.ReadinessNotReady, true)
	pod := newTestPod("web-1", webLabels)

	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "default"}},
		web, previous, pod,
		newOwnedPDB(previous, pod, intstr.FromInt32(0)), // The Pod's PDB is still owned by the WorkloadClass it used to match.
	).Build()
	r := &WorkloadClassReconciler{Client: c, Scheme: scheme}

	got := map[string]bool{}
	for _, req := range r.findWorkloadClassesForPod(t.Context(), pod) {
		got[req.Name] = true
	}
	if want := map[string]bool{"web": true, "previous": true}; !reflect.DeepEqual(got, want) {
		t.Errorf("findWorkloadClassesForPod() = %v, want %v", got, want)
	}
}

func makeWC(name string, creationTime metav1.Time) *workloadsv1.WorkloadClass {
	return &workloadsv1.WorkloadClass{
		ObjectMeta: metav1.ObjectMeta{
			Name:              name,
			Namespace:         "default",
			UID:               types.UID("uid-" + name), // Required for SetControllerReference
			CreationTimestamp: creationTime,
		},
		Spec: workloadsv1.WorkloadClassSpec{
			PodSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "test"}},
		},
		Status: workloadsv1.WorkloadClassStatus{
			MaintenanceReadiness: workloadsv1.ReadinessReady,
		},
	}
}

func TestPlacementPluginCondition(t *testing.T) {
	testCases := []struct {
		name           string
		wc             *workloadsv1.WorkloadClass
		wantNil        bool
		wantStatus     metav1.ConditionStatus
		wantReason     string
		wantMessageSub string
		wantGen        int64
	}{
		{
			name: "no_infrastructure_profile_ref_returns_nil",
			wc: &workloadsv1.WorkloadClass{
				ObjectMeta: metav1.ObjectMeta{
					Name:       "wc-no-ref",
					Namespace:  "default",
					Generation: 1,
				},
			},
			wantNil: true,
		},
		{
			name: "infrastructure_profile_ref_with_no_existing_condition_returns_plugin_pending",
			wc: &workloadsv1.WorkloadClass{
				ObjectMeta: metav1.ObjectMeta{
					Name:       "wc-pending",
					Namespace:  "default",
					Generation: 2,
				},
				Spec: workloadsv1.WorkloadClassSpec{
					InfrastructureProfileRef: &workloadsv1.InfrastructureProfileReference{
						Group: "workloads.gke.io",
						Kind:  "GKESpotPlacementPolicy",
						Name:  "gke-t2d-spot",
					},
				},
			},
			wantNil:        false,
			wantStatus:     metav1.ConditionFalse,
			wantReason:     workloadsv1.ReasonPluginPending,
			wantMessageSub: "Waiting for plugin controller to reconcile GKESpotPlacementPolicy",
			wantGen:        2,
		},
		{
			name: "existing_condition_matching_generation_is_preserved",
			wc: &workloadsv1.WorkloadClass{
				ObjectMeta: metav1.ObjectMeta{
					Name:       "wc-attached",
					Namespace:  "default",
					Generation: 3,
				},
				Spec: workloadsv1.WorkloadClassSpec{
					InfrastructureProfileRef: &workloadsv1.InfrastructureProfileReference{
						Group: "workloads.gke.io",
						Kind:  "GKESpotPlacementPolicy",
						Name:  "gke-t2d-spot",
					},
				},
				Status: workloadsv1.WorkloadClassStatus{
					Conditions: []metav1.Condition{
						{
							Type:               workloadsv1.ConditionTypePlacementPluginAttached,
							Status:             metav1.ConditionTrue,
							Reason:             workloadsv1.ReasonProfileResolved,
							Message:            "GKESpotPlacementPolicy gke-t2d-spot attached",
							ObservedGeneration: 3,
						},
					},
				},
			},
			wantNil:        false,
			wantStatus:     metav1.ConditionTrue,
			wantReason:     workloadsv1.ReasonProfileResolved,
			wantMessageSub: "GKESpotPlacementPolicy gke-t2d-spot attached",
			wantGen:        3,
		},
		{
			name: "existing_condition_with_stale_generation_resets_to_plugin_pending",
			wc: &workloadsv1.WorkloadClass{
				ObjectMeta: metav1.ObjectMeta{
					Name:       "wc-stale-gen",
					Namespace:  "default",
					Generation: 4,
				},
				Spec: workloadsv1.WorkloadClassSpec{
					InfrastructureProfileRef: &workloadsv1.InfrastructureProfileReference{
						Group: "workloads.gke.io",
						Kind:  "GKESpotPlacementPolicy",
						Name:  "gke-t2d-spot",
					},
				},
				Status: workloadsv1.WorkloadClassStatus{
					Conditions: []metav1.Condition{
						{
							Type:               workloadsv1.ConditionTypePlacementPluginAttached,
							Status:             metav1.ConditionTrue,
							Reason:             workloadsv1.ReasonProfileResolved,
							Message:            "GKESpotPlacementPolicy gke-t2d-spot attached",
							ObservedGeneration: 3,
						},
					},
				},
			},
			wantNil:        false,
			wantStatus:     metav1.ConditionFalse,
			wantReason:     workloadsv1.ReasonPluginPending,
			wantMessageSub: "Waiting for plugin controller to reconcile GKESpotPlacementPolicy",
			wantGen:        4,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			got := placementPluginCondition(context.Background(), tc.wc)
			if tc.wantNil {
				if got != nil {
					t.Fatalf("placementPluginCondition() = %+v, want nil", got)
				}
				return
			}
			if got == nil {
				t.Fatal("placementPluginCondition() = nil, want non-nil condition")
			}
			if got.Type != workloadsv1.ConditionTypePlacementPluginAttached {
				t.Errorf("got Type = %q, want %q", got.Type, workloadsv1.ConditionTypePlacementPluginAttached)
			}
			if got.Status != tc.wantStatus {
				t.Errorf("got Status = %q, want %q", got.Status, tc.wantStatus)
			}
			if got.Reason != tc.wantReason {
				t.Errorf("got Reason = %q, want %q", got.Reason, tc.wantReason)
			}
			if !strings.Contains(got.Message, tc.wantMessageSub) {
				t.Errorf("got Message = %q, want substring %q", got.Message, tc.wantMessageSub)
			}
			if got.ObservedGeneration != tc.wantGen {
				t.Errorf("got ObservedGeneration = %d, want %d", got.ObservedGeneration, tc.wantGen)
			}
		})
	}
}

func TestReconcileConditions(t *testing.T) {
	testCases := []struct {
		name        string
		validation  metav1.Condition
		placement   *metav1.Condition
		wantStatus  metav1.ConditionStatus
		wantReason  string
		wantMessage string
	}{
		{
			name: "nil_placement_leaves_validation_unchanged",
			validation: metav1.Condition{
				Type:    workloadsv1.ConditionTypeValidated,
				Status:  metav1.ConditionTrue,
				Reason:  workloadsv1.ReasonValidationPassed,
				Message: "WorkloadClass adheres to all Guardrail constraints",
			},
			placement:   nil,
			wantStatus:  metav1.ConditionTrue,
			wantReason:  workloadsv1.ReasonValidationPassed,
			wantMessage: "WorkloadClass adheres to all Guardrail constraints",
		},
		{
			name: "attached_placement_leaves_passing_validation_unchanged",
			validation: metav1.Condition{
				Type:    workloadsv1.ConditionTypeValidated,
				Status:  metav1.ConditionTrue,
				Reason:  workloadsv1.ReasonValidationPassed,
				Message: "WorkloadClass adheres to all Guardrail constraints",
			},
			placement: &metav1.Condition{
				Type:   workloadsv1.ConditionTypePlacementPluginAttached,
				Status: metav1.ConditionTrue,
				Reason: workloadsv1.ReasonProfileResolved,
			},
			wantStatus:  metav1.ConditionTrue,
			wantReason:  workloadsv1.ReasonValidationPassed,
			wantMessage: "WorkloadClass adheres to all Guardrail constraints",
		},
		{
			name: "attached_placement_leaves_failing_validation_unchanged",
			validation: metav1.Condition{
				Type:    workloadsv1.ConditionTypeValidated,
				Status:  metav1.ConditionFalse,
				Reason:  workloadsv1.ReasonValidationFailed,
				Message: "number of windows exceeds guardrail limit 2",
			},
			placement: &metav1.Condition{
				Type:   workloadsv1.ConditionTypePlacementPluginAttached,
				Status: metav1.ConditionTrue,
				Reason: workloadsv1.ReasonProfileResolved,
			},
			wantStatus:  metav1.ConditionFalse,
			wantReason:  workloadsv1.ReasonValidationFailed,
			wantMessage: "number of windows exceeds guardrail limit 2",
		},
		{
			name: "unattached_placement_marks_passing_validation_as_failed_with_clean_message",
			validation: metav1.Condition{
				Type:    workloadsv1.ConditionTypeValidated,
				Status:  metav1.ConditionTrue,
				Reason:  workloadsv1.ReasonValidationPassed,
				Message: "WorkloadClass adheres to all Guardrail constraints",
			},
			placement: &metav1.Condition{
				Type:   workloadsv1.ConditionTypePlacementPluginAttached,
				Status: metav1.ConditionFalse,
				Reason: workloadsv1.ReasonPluginPending,
			},
			wantStatus:  metav1.ConditionFalse,
			wantReason:  workloadsv1.ReasonValidationFailed,
			wantMessage: "WorkloadClass references an infrastructure profile, but the plugin has not attached",
		},
		{
			name: "unattached_placement_with_message_surfaces_details_in_validation",
			validation: metav1.Condition{
				Type:    workloadsv1.ConditionTypeValidated,
				Status:  metav1.ConditionTrue,
				Reason:  workloadsv1.ReasonValidationPassed,
				Message: "WorkloadClass adheres to all Guardrail constraints",
			},
			placement: &metav1.Condition{
				Type:    workloadsv1.ConditionTypePlacementPluginAttached,
				Status:  metav1.ConditionFalse,
				Reason:  workloadsv1.ReasonPluginResolutionFailed,
				Message: "GKESpotPlacementPolicy 'gke-t2d-spot' not found",
			},
			wantStatus:  metav1.ConditionFalse,
			wantReason:  workloadsv1.ReasonValidationFailed,
			wantMessage: "WorkloadClass references an infrastructure profile, but the plugin has not attached: GKESpotPlacementPolicy 'gke-t2d-spot' not found",
		},
		{
			name: "unattached_placement_appends_to_existing_validation_failures",
			validation: metav1.Condition{
				Type:    workloadsv1.ConditionTypeValidated,
				Status:  metav1.ConditionFalse,
				Reason:  workloadsv1.ReasonValidationFailed,
				Message: "number of windows exceeds guardrail limit 2",
			},
			placement: &metav1.Condition{
				Type:   workloadsv1.ConditionTypePlacementPluginAttached,
				Status: metav1.ConditionFalse,
				Reason: workloadsv1.ReasonPluginPending,
			},
			wantStatus:  metav1.ConditionFalse,
			wantReason:  workloadsv1.ReasonValidationFailed,
			wantMessage: "number of windows exceeds guardrail limit 2; WorkloadClass references an infrastructure profile, but the plugin has not attached",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			v := tc.validation
			reconcileConditions(&v, tc.placement)
			if v.Status != tc.wantStatus {
				t.Errorf("got Status = %q, want %q", v.Status, tc.wantStatus)
			}
			if v.Reason != tc.wantReason {
				t.Errorf("got Reason = %q, want %q", v.Reason, tc.wantReason)
			}
			if v.Message != tc.wantMessage {
				t.Errorf("got Message = %q, want %q", v.Message, tc.wantMessage)
			}
		})
	}
}

func TestGuardrailCapacityConstraints(t *testing.T) {
	testCases := []struct {
		name            string
		guardrailJSONs  []string
		wantEnforcement workloadsv1.EnforcementMode
		wantMinRatio    int
		wantFallback    bool
		wantErr         bool
	}{
		{
			name:            "empty_guardrails_returns_defaults",
			guardrailJSONs:  nil,
			wantEnforcement: workloadsv1.AllowedEnforcementMode,
			wantMinRatio:    0,
			wantFallback:    true,
		},
		{
			name: "most_restrictive_across_multiple_guardrails",
			guardrailJSONs: []string{
				`{"enforcementMode": "Allowed", "minSpotRatio": "20%", "fallback": {"allowFallbackToOnDemand": true}}`,
				`{"enforcementMode": "Required", "minSpotRatio": "60%"}`,
			},
			wantEnforcement: workloadsv1.RequiredEnforcementMode,
			wantMinRatio:    60,
			wantFallback:    true,
		},
		{
			name: "forbidden_overrides_required_and_resets_min_spot_ratio_to_zero",
			guardrailJSONs: []string{
				`{"enforcementMode": "Required", "minSpotRatio": "50%"}`,
				`{"enforcementMode": "Forbidden", "fallback": {"allowFallbackToOnDemand": false}}`,
			},
			wantEnforcement: workloadsv1.ForbiddenEnforcementMode,
			wantMinRatio:    0,
			wantFallback:    false,
		},
		{
			name: "forbidden_preceding_required_is_not_overwritten",
			guardrailJSONs: []string{
				`{"enforcementMode": "Forbidden"}`,
				`{"enforcementMode": "Required", "minSpotRatio": "50%"}`,
			},
			wantEnforcement: workloadsv1.ForbiddenEnforcementMode,
			wantMinRatio:    0,
			wantFallback:    true,
		},
		{
			name: "fallback_disallowed_by_zero_max_fallback_ratio",
			guardrailJSONs: []string{
				`{"fallback": {"maxFallbackRatio": "0%"}}`,
			},
			wantEnforcement: workloadsv1.AllowedEnforcementMode,
			wantMinRatio:    0,
			wantFallback:    false,
		},
		{
			name: "malformed_guardrail_json_returns_error_and_still_processes_valid_guardrails",
			guardrailJSONs: []string{
				`{"unknownField": true}`,
				`{"enforcementMode": "Required", "minSpotRatio": "50%"}`,
			},
			wantEnforcement: workloadsv1.RequiredEnforcementMode,
			wantMinRatio:    50,
			wantFallback:    true,
			wantErr:         true,
		},
		{
			name: "invalid_guardrail_min_spot_ratio_returns_error",
			guardrailJSONs: []string{
				`{"enforcementMode": "Required", "minSpotRatio": "invalid%"}`,
			},
			wantEnforcement: workloadsv1.RequiredEnforcementMode,
			wantMinRatio:    0,
			wantFallback:    true,
			wantErr:         true,
		},
		{
			name: "out_of_range_guardrail_min_spot_ratio_returns_error",
			guardrailJSONs: []string{
				`{"enforcementMode": "Required", "minSpotRatio": "150%"}`,
			},
			wantEnforcement: workloadsv1.RequiredEnforcementMode,
			wantMinRatio:    0,
			wantFallback:    true,
			wantErr:         true,
		},
		{
			name: "negative_guardrail_min_spot_ratio_returns_error",
			guardrailJSONs: []string{
				`{"minSpotRatio": "-10%"}`,
			},
			wantEnforcement: workloadsv1.AllowedEnforcementMode,
			wantMinRatio:    0,
			wantFallback:    true,
			wantErr:         true,
		},
		{
			name: "unsuffixed_guardrail_min_spot_ratio_returns_error",
			guardrailJSONs: []string{
				`{"minSpotRatio": "60"}`,
			},
			wantEnforcement: workloadsv1.AllowedEnforcementMode,
			wantMinRatio:    0,
			wantFallback:    true,
			wantErr:         true,
		},
		{
			name: "invalid_guardrail_enforcement_mode_returns_error",
			guardrailJSONs: []string{
				`{"enforcementMode": "InvalidMode"}`,
			},
			wantEnforcement: workloadsv1.AllowedEnforcementMode,
			wantMinRatio:    0,
			wantFallback:    true,
			wantErr:         true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			guardrails := make([]workloadsv1.WorkloadClassGuardrail, 0, len(tc.guardrailJSONs))
			for i, raw := range tc.guardrailJSONs {
				guardrails = append(guardrails, workloadsv1.WorkloadClassGuardrail{
					ObjectMeta: metav1.ObjectMeta{Name: "g-" + string(rune('a'+i))},
					Spec: workloadsv1.WorkloadClassGuardrailSpec{
						PluginConstraints: &workloadsv1.PluginConstraints{
							Placement: []workloadsv1.PluginConstraint{
								{
									Name:       workloadsv1.PluginNameGKESpotPlacement,
									Parameters: &apiextensionsv1.JSON{Raw: []byte(raw)},
								},
							},
						},
					},
				})
			}

			gotEnforcement, gotMinRatio, gotFallback, err := guardrailCapacityConstraints(context.Background(), guardrails)
			if (err != nil) != tc.wantErr {
				t.Errorf("got err = %v, wantErr %v", err, tc.wantErr)
			}
			if gotEnforcement != tc.wantEnforcement {
				t.Errorf("got enforcementMode = %q, want %q", gotEnforcement, tc.wantEnforcement)
			}
			if gotMinRatio != tc.wantMinRatio {
				t.Errorf("got minSpotRatio = %d, want %d", gotMinRatio, tc.wantMinRatio)
			}
			if gotFallback != tc.wantFallback {
				t.Errorf("got allowFallback = %v, want %v", gotFallback, tc.wantFallback)
			}
		})
	}
}

func TestValidateCapacityStrategy(t *testing.T) {
	testCases := []struct {
		name             string
		capacityStrategy *workloadsv1.CapacityStrategy
		guardrailJSONs   []string
		wantViolations   []string
	}{
		{
			name: "no_guardrails_is_valid",
			capacityStrategy: &workloadsv1.CapacityStrategy{
				Type:           workloadsv1.SpotPlacementTypeSpot,
				SpotRatio:      "50%",
				FallbackAction: workloadsv1.FallbackActionFallbackToOnDemand,
			},
			guardrailJSONs: nil,
			wantViolations: nil,
		},
		{
			name:             "nil_capacity_strategy_allowed_when_enforcement_is_allowed",
			capacityStrategy: nil,
			guardrailJSONs:   []string{`{"enforcementMode": "Allowed", "minSpotRatio": "50%"}`},
			wantViolations:   nil,
		},
		{
			name: "on_demand_allowed_when_enforcement_is_allowed_with_min_spot_ratio",
			capacityStrategy: &workloadsv1.CapacityStrategy{
				Type: workloadsv1.SpotPlacementTypeOnDemand,
			},
			guardrailJSONs: []string{`{"enforcementMode": "Allowed", "minSpotRatio": "50%"}`},
			wantViolations: nil,
		},
		{
			name:             "nil_capacity_strategy_fails_when_enforcement_is_required",
			capacityStrategy: nil,
			guardrailJSONs:   []string{`{"enforcementMode": "Required"}`},
			wantViolations:   []string{"capacityStrategy is required when guardrail enforcementMode is Required"},
		},
		{
			name: "on_demand_fails_when_enforcement_is_required",
			capacityStrategy: &workloadsv1.CapacityStrategy{
				Type: workloadsv1.SpotPlacementTypeOnDemand,
			},
			guardrailJSONs: []string{`{"enforcementMode": "Required"}`},
			wantViolations: []string{"capacityStrategy type OnDemand is not allowed when guardrail enforcementMode is Required"},
		},
		{
			name: "zero_spot_ratio_fails_when_enforcement_is_required",
			capacityStrategy: &workloadsv1.CapacityStrategy{
				Type:      workloadsv1.SpotPlacementTypeSpot,
				SpotRatio: "0%",
			},
			guardrailJSONs: []string{`{"enforcementMode": "Required"}`},
			wantViolations: []string{"spotRatio cannot be 0% when guardrail enforcementMode is Required"},
		},
		{
			name: "spot_fails_when_enforcement_is_forbidden",
			capacityStrategy: &workloadsv1.CapacityStrategy{
				Type: workloadsv1.SpotPlacementTypeSpot,
			},
			guardrailJSONs: []string{`{"enforcementMode": "Forbidden"}`},
			wantViolations: []string{"capacityStrategy type Spot is not allowed when guardrail enforcementMode is Forbidden"},
		},
		{
			name: "spot_ratio_below_guardrail_min_spot_ratio_fails",
			capacityStrategy: &workloadsv1.CapacityStrategy{
				Type:      workloadsv1.SpotPlacementTypeSpot,
				SpotRatio: "40%",
			},
			guardrailJSONs: []string{
				`{"minSpotRatio": "30%"}`,
				`{"minSpotRatio": "60%"}`,
			},
			wantViolations: []string{"spotRatio 40% is less than guardrail minSpotRatio 60%"},
		},
		{
			name: "fallback_to_on_demand_fails_when_guardrail_disallows_fallback",
			capacityStrategy: &workloadsv1.CapacityStrategy{
				Type:           workloadsv1.SpotPlacementTypeSpot,
				SpotRatio:      "80%",
				FallbackAction: workloadsv1.FallbackActionFallbackToOnDemand,
			},
			guardrailJSONs: []string{
				`{"fallback": {"allowFallbackToOnDemand": false}}`,
			},
			wantViolations: []string{"fallback action FallbackToOnDemand is not allowed when guardrail disallows fallback to OnDemand"},
		},
		{
			name: "multiple_simultaneous_violations_are_all_returned",
			capacityStrategy: &workloadsv1.CapacityStrategy{
				Type:           workloadsv1.SpotPlacementTypeSpot,
				SpotRatio:      "40%",
				FallbackAction: workloadsv1.FallbackActionFallbackToOnDemand,
			},
			guardrailJSONs: []string{
				`{"minSpotRatio": "60%", "fallback": {"allowFallbackToOnDemand": false}}`,
			},
			wantViolations: []string{
				"spotRatio 40% is less than guardrail minSpotRatio 60%",
				"fallback action FallbackToOnDemand is not allowed when guardrail disallows fallback to OnDemand",
			},
		},
		{
			name:             "empty_capacity_strategy_uses_defaults_and_passes_required_guardrail",
			capacityStrategy: &workloadsv1.CapacityStrategy{},
			guardrailJSONs: []string{
				`{"enforcementMode": "Required", "minSpotRatio": "80%", "fallback": {"allowFallbackToOnDemand": false}}`,
			},
			wantViolations: nil,
		},
		{
			name: "valid_spot_capacity_strategy_passes_all_constraints",
			capacityStrategy: &workloadsv1.CapacityStrategy{
				Type:           workloadsv1.SpotPlacementTypeSpot,
				SpotRatio:      "80%",
				FallbackAction: workloadsv1.FallbackActionFail,
			},
			guardrailJSONs: []string{
				`{"enforcementMode": "Required", "minSpotRatio": "60%", "fallback": {"allowFallbackToOnDemand": false}}`,
			},
			wantViolations: nil,
		},
		{
			name:             "malformed_guardrail_parameters_fails_closed",
			capacityStrategy: nil,
			guardrailJSONs: []string{
				`{"unknownField": true}`,
			},
			wantViolations: []string{
				`failed to parse guardrail parameters: guardrail g-a: json: unknown field "unknownField"`,
			},
		},
		{
			name: "invalid_spot_ratio_fails_closed",
			capacityStrategy: &workloadsv1.CapacityStrategy{
				Type:      workloadsv1.SpotPlacementTypeSpot,
				SpotRatio: "invalid%",
			},
			guardrailJSONs: []string{
				`{"enforcementMode": "Required", "minSpotRatio": "60%"}`,
			},
			wantViolations: []string{
				`invalid spotRatio "invalid%": strconv.Atoi: parsing "invalid": invalid syntax`,
			},
		},
		{
			name: "out_of_range_guardrail_min_spot_ratio_fails_closed",
			capacityStrategy: &workloadsv1.CapacityStrategy{
				Type:      workloadsv1.SpotPlacementTypeSpot,
				SpotRatio: "80%",
			},
			guardrailJSONs: []string{
				`{"enforcementMode": "Required", "minSpotRatio": "150%"}`,
			},
			wantViolations: []string{
				`failed to parse guardrail parameters: guardrail g-a has invalid minSpotRatio "150%": must be between 0% and 100%`,
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			guardrails := make([]workloadsv1.WorkloadClassGuardrail, 0, len(tc.guardrailJSONs))
			for i, raw := range tc.guardrailJSONs {
				guardrails = append(guardrails, workloadsv1.WorkloadClassGuardrail{
					ObjectMeta: metav1.ObjectMeta{Name: "g-" + string(rune('a'+i))},
					Spec: workloadsv1.WorkloadClassGuardrailSpec{
						PluginConstraints: &workloadsv1.PluginConstraints{
							Placement: []workloadsv1.PluginConstraint{
								{
									Name:       workloadsv1.PluginNameGKESpotPlacement,
									Parameters: &apiextensionsv1.JSON{Raw: []byte(raw)},
								},
							},
						},
					},
				})
			}

			wc := &workloadsv1.WorkloadClass{
				ObjectMeta: metav1.ObjectMeta{Name: "test-wc"},
				Spec: workloadsv1.WorkloadClassSpec{
					CapacityStrategy: tc.capacityStrategy,
				},
			}
			guardrailList := &workloadsv1.WorkloadClassGuardrailList{Items: guardrails}

			got := validateCapacityStrategy(context.Background(), wc, guardrailList)
			if len(got) != len(tc.wantViolations) {
				t.Fatalf("got violations %v, want %v", got, tc.wantViolations)
			}
			for i := range got {
				if got[i] != tc.wantViolations[i] {
					t.Errorf("violation[%d] = %q, want %q", i, got[i], tc.wantViolations[i])
				}
			}
		})
	}
}

func TestObservabilityConditions(t *testing.T) {
	cZero := matchedPodsCondition(2, podGovernanceSummary{})
	if cZero.Status != metav1.ConditionFalse || cZero.Reason != workloadsv1.ReasonZeroMatchedPods {
		t.Errorf("matchedPodsCondition(0) = (%v, %v), want (False, ZeroMatchedPods)", cZero.Status, cZero.Reason)
	}
	cOne := matchedPodsCondition(2, podGovernanceSummary{matchedCount: 1})
	cFive := matchedPodsCondition(2, podGovernanceSummary{matchedCount: 5})
	if cOne.Status != metav1.ConditionTrue || cOne.Reason != workloadsv1.ReasonPodsMatched || cOne.Message != cFive.Message {
		t.Errorf("matchedPodsCondition not count-free: 1=%q 5=%q", cOne.Message, cFive.Message)
	}
	conds := []metav1.Condition{cOne}
	if meta.SetStatusCondition(&conds, cFive) {
		t.Errorf("expected no condition change when matched pod count changed from 1 to 5")
	}

	sNone := shadowedByUserPDBCondition(2, podGovernanceSummary{})
	if sNone.Status != metav1.ConditionFalse || sNone.Reason != workloadsv1.ReasonNotShadowed {
		t.Errorf("shadowedByUserPDBCondition(0) = (%v, %v), want (False, NotShadowed)", sNone.Status, sNone.Reason)
	}
	sOne := shadowedByUserPDBCondition(2, podGovernanceSummary{shadowedCount: 1, shadowingPDBs: []string{"pdb-1"}})
	sMany := shadowedByUserPDBCondition(2, podGovernanceSummary{shadowedCount: 4, shadowingPDBs: []string{"pdb-1", "pdb-2"}})
	if sOne.Status != metav1.ConditionTrue || sOne.Reason != workloadsv1.ReasonShadowedByUserPDB || sOne.Message != sMany.Message {
		t.Errorf("shadowedByUserPDBCondition not count/list-free: 1=%q many=%q", sOne.Message, sMany.Message)
	}
	if msg := shadowedByUserPDBEventMessage(4, []string{"p1", "p2", "p3", "p4", "p5", "p6", "p7"}); !strings.Contains(msg, "and 2 more") {
		t.Errorf("shadowedByUserPDBEventMessage() = %q, want 'and 2 more'", msg)
	}

	cBad := matchedPodsCondition(2, podGovernanceSummary{invalidSelector: true})
	sBad := shadowedByUserPDBCondition(2, podGovernanceSummary{invalidSelector: true})
	if cBad.Status != metav1.ConditionUnknown || cBad.Reason != workloadsv1.ReasonInvalidPodSelector ||
		sBad.Status != metav1.ConditionUnknown || sBad.Reason != workloadsv1.ReasonInvalidPodSelector {
		t.Errorf("invalid selector conditions = (%v/%v, %v/%v), want Unknown/InvalidPodSelector", cBad.Status, cBad.Reason, sBad.Status, sBad.Reason)
	}
}

func TestObservabilityConflictRetryAndEnforcedAndInvalidSelector(t *testing.T) {
	scheme := newTestScheme(t)
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "default"}}
	pod := newTestPod("web-0", map[string]string{"app": "web"})
	wc := &workloadsv1.WorkloadClass{
		ObjectMeta: metav1.ObjectMeta{Name: "web-wc", Namespace: "default", Generation: 1},
		Spec:       workloadsv1.WorkloadClassSpec{PodSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "web"}}},
	}
	userPDB := &policyv1.PodDisruptionBudget{
		ObjectMeta: metav1.ObjectMeta{Name: "user-pdb", Namespace: "default"},
		Spec:       policyv1.PodDisruptionBudgetSpec{Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "web"}}},
	}

	var failOnce = true
	rec := events.NewFakeRecorder(10)
	c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&workloadsv1.WorkloadClass{}).
		WithObjects(ns, pod, wc, userPDB).
		WithInterceptorFuncs(interceptor.Funcs{
			SubResourceUpdate: func(ctx context.Context, cl client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
				if failOnce && sub == "status" {
					failOnce = false
					return errors.NewConflict(schema.GroupResource{Group: "workloads.gke.io", Resource: "workloadclasses"}, obj.GetName(), nil)
				}
				return cl.SubResource(sub).Update(ctx, obj, opts...)
			},
		}).Build()
	r := &WorkloadClassReconciler{Client: c, Scheme: scheme, Recorder: rec}
	req := reconcile.Request{NamespacedName: types.NamespacedName{Name: "web-wc", Namespace: "default"}}

	if _, err := r.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("first Reconcile err = %v, want internal retry on single 409 conflict to succeed", err)
	}
	if failOnce {
		t.Fatal("expected injected 409 conflict to be exercised")
	}
	if len(rec.Events) != 1 || !strings.Contains(<-rec.Events, "'user-pdb'") {
		t.Fatalf("expected 1 ShadowedByUserPDB warning event after 409 retry")
	}
	if _, err := r.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("repeat Reconcile err = %v", err)
	}
	if len(rec.Events) != 0 {
		t.Fatalf("expected 0 duplicate events on repeat reconcile, got %d", len(rec.Events))
	}

	// Non-enforced WorkloadClass reports MatchedPods=False when namespace pins another class.
	enforcedNS := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
		Name: "enforced", Labels: map[string]string{workloadsv1.EnforcedClassLabel: "primary"},
	}}
	primary := &workloadsv1.WorkloadClass{ObjectMeta: metav1.ObjectMeta{Name: "primary", Namespace: "enforced"}}
	other := &workloadsv1.WorkloadClass{
		ObjectMeta: metav1.ObjectMeta{Name: "other", Namespace: "enforced"},
		Spec:       workloadsv1.WorkloadClassSpec{PodSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "web"}}},
	}
	epod := newTestPod("web-1", map[string]string{"app": "web"})
	epod.Namespace = "enforced"
	ec := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&workloadsv1.WorkloadClass{}).
		WithObjects(enforcedNS, primary, other, epod).Build()
	er := &WorkloadClassReconciler{Client: ec, Scheme: scheme}
	for _, name := range []string{"primary", "other"} {
		if _, err := er.Reconcile(t.Context(), reconcile.Request{NamespacedName: types.NamespacedName{Name: name, Namespace: "enforced"}}); err != nil {
			t.Fatalf("Reconcile(%s) err = %v", name, err)
		}
	}
	gotPrimary, gotOther := &workloadsv1.WorkloadClass{}, &workloadsv1.WorkloadClass{}
	_ = ec.Get(t.Context(), types.NamespacedName{Name: "primary", Namespace: "enforced"}, gotPrimary)
	_ = ec.Get(t.Context(), types.NamespacedName{Name: "other", Namespace: "enforced"}, gotOther)
	if !meta.IsStatusConditionTrue(gotPrimary.Status.Conditions, workloadsv1.ConditionTypeMatchedPods) {
		t.Errorf("enforced class MatchedPods want True, got %v", meta.FindStatusCondition(gotPrimary.Status.Conditions, workloadsv1.ConditionTypeMatchedPods))
	}
	if !meta.IsStatusConditionFalse(gotOther.Status.Conditions, workloadsv1.ConditionTypeMatchedPods) {
		t.Errorf("non-enforced class MatchedPods want False, got %v", meta.FindStatusCondition(gotOther.Status.Conditions, workloadsv1.ConditionTypeMatchedPods))
	}

	// Unparsable PodSelector sets Validated=False (ValidationFailed) with and without guardrails.
	badWC := &workloadsv1.WorkloadClass{
		ObjectMeta: metav1.ObjectMeta{Name: "bad", Namespace: "default"},
		Spec: workloadsv1.WorkloadClassSpec{
			PodSelector: &metav1.LabelSelector{
				MatchExpressions: []metav1.LabelSelectorRequirement{{Key: "app", Operator: "BadOp"}},
			},
		},
	}
	for _, guardrails := range []*workloadsv1.WorkloadClassGuardrailList{{}, {Items: []workloadsv1.WorkloadClassGuardrail{{}}}} {
		cond := validatedCondition(t.Context(), badWC, guardrails, nil)
		if cond.Reason != workloadsv1.ReasonValidationFailed || protectsPods(cond.Reason, len(guardrails.Items) > 0) {
			t.Errorf("validatedCondition(invalid selector, guardrails=%d) = %v, want non-protecting ValidationFailed", len(guardrails.Items), cond)
		}
	}
	if sum, err := r.classifyClassPods(t.Context(), badWC, nil, []workloadsv1.WorkloadClass{*badWC}, nil); err != nil || !sum.invalidSelector {
		t.Errorf("classifyClassPods(invalid selector) = (%+v, %v), want invalidSelector=true", sum, err)
	}
}

func TestDeriveLastDisruptionTime(t *testing.T) {
	base := time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)
	delTime := metav1.NewTime(base.Add(48 * time.Hour))

	makePod := func(name string, created time.Time, phase corev1.PodPhase, terminating bool) corev1.Pod {
		p := corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default", CreationTimestamp: metav1.NewTime(created)},
			Status:     corev1.PodStatus{Phase: phase},
		}
		if terminating {
			p.DeletionTimestamp = &delTime
		}
		return p
	}

	wcWith := func(created time.Time, last *time.Time) *workloadsv1.WorkloadClass {
		wc := &workloadsv1.WorkloadClass{ObjectMeta: metav1.ObjectMeta{Name: "wc", Namespace: "default", CreationTimestamp: metav1.NewTime(created)}}
		if last != nil {
			t := metav1.NewTime(*last)
			wc.Status.LastDisruptionTime = &t
		}
		return wc
	}

	day2 := base.Add(48 * time.Hour)
	day3 := base.Add(72 * time.Hour)
	day4 := base.Add(96 * time.Hour)

	tests := []struct {
		name     string
		wc       *workloadsv1.WorkloadClass
		pods     []corev1.Pod
		wantOK   bool
		wantTime time.Time
	}{
		{name: "nil_wc", wc: nil, wantOK: false},
		{name: "no_pods", wc: wcWith(base, nil), wantOK: false},
		{
			name:   "only_terminating_and_terminal_pods",
			wc:     wcWith(base, nil),
			pods:   []corev1.Pod{makePod("term", day2, corev1.PodRunning, true), makePod("done", day2, corev1.PodSucceeded, false), makePod("fail", day2, corev1.PodFailed, false)},
			wantOK: false,
		},
		{
			name:   "partial_replacement_keeps_baseline_when_one_old_pod_remains",
			wc:     wcWith(base, nil),
			pods:   []corev1.Pod{makePod("old", base, corev1.PodRunning, false), makePod("new", day3, corev1.PodRunning, false)},
			wantOK: false,
		},
		{
			name:     "all_active_pods_newer_advances_to_oldest_active_pod",
			wc:       wcWith(base, nil),
			pods:     []corev1.Pod{makePod("old-terminating", base, corev1.PodRunning, true), makePod("new-1", day3.Add(500*time.Millisecond), corev1.PodRunning, false), makePod("new-2", day4, corev1.PodRunning, false)},
			wantOK:   true,
			wantTime: day3,
		},
		{
			name:   "subsecond_difference_does_not_churn",
			wc:     wcWith(base, &day3),
			pods:   []corev1.Pod{makePod("same-sec", day3.Add(900*time.Millisecond), corev1.PodRunning, false)},
			wantOK: false,
		},
		{
			name:   "adopting_older_existing_pods_never_moves_backwards",
			wc:     wcWith(day3, nil),
			pods:   []corev1.Pod{makePod("preexisting", base, corev1.PodRunning, false)},
			wantOK: false,
		},
		{
			name:     "advances_beyond_prior_last_disruption_time",
			wc:       wcWith(base, &day2),
			pods:     []corev1.Pod{makePod("rolled-1", day3, corev1.PodRunning, false), makePod("rolled-2", day4, corev1.PodRunning, false)},
			wantOK:   true,
			wantTime: day3,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := deriveLastDisruptionTime(tc.wc, tc.pods)
			if ok != tc.wantOK {
				t.Fatalf("deriveLastDisruptionTime() ok = %v, want %v (got=%v)", ok, tc.wantOK, got)
			}
			if ok && !got.Time.Equal(tc.wantTime) {
				t.Errorf("deriveLastDisruptionTime() = %v, want %v", got.Time, tc.wantTime)
			}
		})
	}
}

func TestReconcile_OverdueResetsOnlyAfterAllGovernedPodsReplaced(t *testing.T) {
	sc := newTestScheme(t)
	now := time.Now().UTC().Truncate(time.Second)
	tenDaysAgo := now.AddDate(0, 0, -10)
	notToday := now.AddDate(0, 0, 2).Weekday().String()
	appLabels := map[string]string{"app": "drain-demo"}

	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "default"}}
	guardrail := &workloadsv1.WorkloadClassGuardrail{
		ObjectMeta: metav1.ObjectMeta{Name: "default"},
		Spec: workloadsv1.WorkloadClassGuardrailSpec{
			Constraints: workloadsv1.Constraints{Disruption: workloadsv1.Disruption{MaxAllowedWindows: 2, MaxNonDisruptionDurationDays: 30}},
		},
	}
	wc := &workloadsv1.WorkloadClass{
		ObjectMeta: metav1.ObjectMeta{Name: "wc", Namespace: "default", UID: types.UID("wc-uid"), CreationTimestamp: metav1.NewTime(tenDaysAgo)},
		Spec: workloadsv1.WorkloadClassSpec{
			PodSelector: &metav1.LabelSelector{MatchLabels: appLabels},
			DisruptionPolicy: workloadsv1.DisruptionPolicy{
				MaxNonDisruptionDurationDays: 7,
				AllowedDisruptionWindows:     []workloadsv1.DisruptionWindow{{Name: "other-day", DaysOfWeek: []string{notToday}, StartTime: "00:00", EndTime: "23:59", TimeZone: "UTC"}},
			},
		},
	}
	pod := func(name string, created time.Time) *corev1.Pod {
		p := newTestPod(name, appLabels)
		p.CreationTimestamp = metav1.NewTime(created)
		p.Status.Phase = corev1.PodRunning
		return p
	}
	p1, p2 := pod("p1", tenDaysAgo), pod("p2", tenDaysAgo)
	fc := fake.NewClientBuilder().WithScheme(sc).WithStatusSubresource(&workloadsv1.WorkloadClass{}).WithObjects(ns, guardrail, wc, p1, p2).Build()
	r := &WorkloadClassReconciler{Client: fc, Scheme: sc, Recorder: events.NewFakeRecorder(10)}
	wcKey := types.NamespacedName{Namespace: "default", Name: "wc"}

	reconcileOnce := func() *workloadsv1.WorkloadClass {
		t.Helper()
		if _, err := r.Reconcile(t.Context(), reconcile.Request{NamespacedName: wcKey}); err != nil {
			t.Fatalf("Reconcile() error = %v", err)
		}
		got := &workloadsv1.WorkloadClass{}
		if err := fc.Get(t.Context(), wcKey, got); err != nil {
			t.Fatalf("Get(wc) error = %v", err)
		}
		return got
	}
	assertPDB := func(podName, wantMaxUnavailable string) {
		t.Helper()
		pdb := &policyv1.PodDisruptionBudget{}
		if err := fc.Get(t.Context(), types.NamespacedName{Namespace: "default", Name: utils.PDBName(podName)}, pdb); err != nil {
			t.Fatalf("Get(pdb %s) error = %v", podName, err)
		}
		if got := pdb.Spec.MaxUnavailable.String(); got != wantMaxUnavailable {
			t.Errorf("PDB for %s maxUnavailable = %q, want %q", podName, got, wantMaxUnavailable)
		}
	}

	// 1. Both pods are 10d old (> 7d limit): class is Overdue and both PDBs are open (100%).
	got := reconcileOnce()
	if got.Status.MaintenanceReadiness != workloadsv1.ReadinessOverdue || got.Status.LastDisruptionTime != nil {
		t.Fatalf("step 1: readiness=%q lastDisruption=%v, want Overdue and nil", got.Status.MaintenanceReadiness, got.Status.LastDisruptionTime)
	}
	assertPDB("p1", "100%")
	assertPDB("p2", "100%")

	// 2. Evict/replace p1 only: p2 is still 10d old, so Overdue must remain active and p2's PDB stays open.
	firstReplacement := now.Add(-time.Minute)
	if err := fc.Delete(t.Context(), p1); err != nil {
		t.Fatalf("Delete(p1) error = %v", err)
	}
	if err := fc.Create(t.Context(), pod("p1-new", firstReplacement)); err != nil {
		t.Fatalf("Create(p1-new) error = %v", err)
	}
	got = reconcileOnce()
	if got.Status.MaintenanceReadiness != workloadsv1.ReadinessOverdue || got.Status.LastDisruptionTime != nil {
		t.Fatalf("step 2 (partial drain): readiness=%q lastDisruption=%v, want Overdue and nil", got.Status.MaintenanceReadiness, got.Status.LastDisruptionTime)
	}
	assertPDB("p2", "100%")
	assertPDB("p1-new", "100%")

	// 3. Evict/replace p2: all active governed pods are now newer than baseline, so LastDisruptionTime
	// advances to the oldest replacement (p1-new), Overdue resets to NotReady, and both PDBs close.
	if err := fc.Delete(t.Context(), p2); err != nil {
		t.Fatalf("Delete(p2) error = %v", err)
	}
	if err := fc.Create(t.Context(), pod("p2-new", now)); err != nil {
		t.Fatalf("Create(p2-new) error = %v", err)
	}
	got = reconcileOnce()
	if got.Status.MaintenanceReadiness != workloadsv1.ReadinessNotReady {
		t.Errorf("step 3 (drain complete): readiness = %q, want NotReady", got.Status.MaintenanceReadiness)
	}
	if got.Status.LastDisruptionTime == nil || !got.Status.LastDisruptionTime.Time.Equal(firstReplacement) {
		t.Errorf("step 3: lastDisruptionTime = %v, want %v", got.Status.LastDisruptionTime, firstReplacement)
	}
	assertPDB("p1-new", "0")
	assertPDB("p2-new", "0")
}

func TestApplyMonotonicLastDisruptionTime(t *testing.T) {
	t1 := metav1.NewTime(time.Date(2026, 11, 2, 0, 0, 0, 0, time.UTC))
	t2 := metav1.NewTime(time.Date(2026, 11, 3, 0, 0, 0, 0, time.UTC))

	wc := &workloadsv1.WorkloadClass{}
	if applyMonotonicLastDisruptionTime(wc, nil) {
		t.Fatalf("expected false for nil next")
	}
	if !applyMonotonicLastDisruptionTime(wc, &t1) || !wc.Status.LastDisruptionTime.Equal(&t1) {
		t.Fatalf("expected initial assignment to %v, got %v", t1, wc.Status.LastDisruptionTime)
	}
	if applyMonotonicLastDisruptionTime(wc, &t1) {
		t.Fatalf("expected false when next equals existing timestamp")
	}
	t2WithSubsec := metav1.NewTime(t2.Add(500 * time.Millisecond))
	wc.Status.LastDisruptionTime = &t2WithSubsec
	if applyMonotonicLastDisruptionTime(wc, &t1) || applyMonotonicLastDisruptionTime(wc, &t2) {
		t.Fatalf("expected false when next is not strictly after truncated existing timestamp")
	}
	t3 := metav1.NewTime(t2.Add(time.Second))
	if !applyMonotonicLastDisruptionTime(wc, &t3) || !wc.Status.LastDisruptionTime.Equal(&t3) {
		t.Fatalf("expected advance to %v, got %v", t3, wc.Status.LastDisruptionTime)
	}
}

func TestValidateSpec_ExcludedSystemNamespaces(t *testing.T) {
	t.Run("default_manager_namespace_when_env_unset", func(t *testing.T) {
		t.Setenv(podNamespaceEnvVar, "")
		for _, ns := range []string{"kube-system", "cert-manager", "workload-class-system"} {
			wc := &workloadsv1.WorkloadClass{ObjectMeta: metav1.ObjectMeta{Name: "test-wc", Namespace: ns}}
			if got := validateSpec(wc); len(got) == 0 {
				t.Errorf("validateSpec(namespace=%q) returned no violation, want excluded-namespace violation", ns)
			}
		}
		for _, ns := range []string{"", "default", "sample", "custom-release-ns"} {
			wc := &workloadsv1.WorkloadClass{ObjectMeta: metav1.ObjectMeta{Name: "test-wc", Namespace: ns}}
			if got := validateSpec(wc); len(got) != 0 {
				t.Errorf("validateSpec(namespace=%q) = %v, want no violation", ns, got)
			}
		}
	})

	t.Run("custom_manager_namespace_from_POD_NAMESPACE", func(t *testing.T) {
		t.Setenv(podNamespaceEnvVar, "custom-release-ns")
		for _, ns := range []string{"kube-system", "cert-manager", "custom-release-ns"} {
			wc := &workloadsv1.WorkloadClass{ObjectMeta: metav1.ObjectMeta{Name: "test-wc", Namespace: ns}}
			if got := validateSpec(wc); len(got) == 0 {
				t.Errorf("validateSpec(namespace=%q) returned no violation, want excluded-namespace violation", ns)
			}
		}
		for _, ns := range []string{"", "default", "workload-class-system"} {
			wc := &workloadsv1.WorkloadClass{ObjectMeta: metav1.ObjectMeta{Name: "test-wc", Namespace: ns}}
			if got := validateSpec(wc); len(got) != 0 {
				t.Errorf("validateSpec(namespace=%q) = %v, want no violation", ns, got)
			}
		}
	})

	t.Run("whitespace_POD_NAMESPACE_falls_back_to_default", func(t *testing.T) {
		t.Setenv(podNamespaceEnvVar, "   ")
		wc := &workloadsv1.WorkloadClass{ObjectMeta: metav1.ObjectMeta{Name: "test-wc", Namespace: "workload-class-system"}}
		if got := validateSpec(wc); len(got) == 0 {
			t.Errorf("validateSpec(namespace=%q) returned no violation, want default fallback exclusion", wc.Namespace)
		}
	})
}

func assertNoPodMatchedByMultiplePDBs(t *testing.T, cl client.Reader) {
	t.Helper()
	pods := &corev1.PodList{}
	if err := cl.List(t.Context(), pods, client.InNamespace("default")); err != nil {
		t.Fatalf("list pods: %v", err)
	}
	pdbs := &policyv1.PodDisruptionBudgetList{}
	if err := cl.List(t.Context(), pdbs, client.InNamespace("default")); err != nil {
		t.Fatalf("list pdbs: %v", err)
	}
	for i := range pods.Items {
		pod := &pods.Items[i]
		if !utils.IsPodActive(pod) {
			continue
		}
		var matches []string
		for j := range pdbs.Items {
			pdb := &pdbs.Items[j]
			if pdb.Spec.Selector == nil {
				continue
			}
			sel, err := metav1.LabelSelectorAsSelector(pdb.Spec.Selector)
			if err == nil && sel.Matches(labels.Set(pod.Labels)) {
				matches = append(matches, pdb.Name)
			}
		}
		if len(matches) > 1 {
			t.Fatalf("Pod %s matched by multiple PDBs: %v", pod.Name, matches)
		}
	}
}

func makeTestGangPod(name, jobset string, created metav1.Time) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: name, Namespace: "default", UID: types.UID("uid-" + name), CreationTimestamp: created,
			Labels: map[string]string{"role": "training", "jobset.sigs.k8s.io/jobset-name": jobset},
		},
	}
}

func TestReconcileGroupPDBs(t *testing.T) {
	scheme := newTestScheme(t)
	now := time.Now().UTC()
	oldTime := metav1.Time{Time: now.Add(-72 * time.Hour)}
	youngTime := metav1.Time{Time: now.Add(-2 * time.Hour)}
	guardrail := &workloadsv1.WorkloadClassGuardrail{
		ObjectMeta: metav1.ObjectMeta{Name: "g-1"},
		Spec: workloadsv1.WorkloadClassGuardrailSpec{
			Constraints: workloadsv1.Constraints{Disruption: workloadsv1.Disruption{MaxNonDisruptionDurationDays: 30}},
		},
	}
	wc := &workloadsv1.WorkloadClass{
		ObjectMeta: metav1.ObjectMeta{Name: "train-wc", Namespace: "default", UID: "wc-uid-1", CreationTimestamp: oldTime},
		Spec: workloadsv1.WorkloadClassSpec{
			PodSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"role": "training"}},
			DisruptionPolicy: workloadsv1.DisruptionPolicy{
				DisruptionUnit:               workloadsv1.DisruptionUnitGroup,
				MinInitialRunDurationDays:    1,
				MaxNonDisruptionDurationDays: 14,
			},
		},
	}
	p1a := makeTestGangPod("gang1-w0", "job-1", oldTime)
	p1b := makeTestGangPod("gang1-w1", "job-1", youngTime)
	p2a := makeTestGangPod("gang2-w0", "job-2", oldTime)
	p2b := makeTestGangPod("gang2-w1", "job-2", oldTime)

	c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&workloadsv1.WorkloadClass{}).
		WithObjects(&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "default"}}, guardrail, wc, p1a, p1b, p2a, p2b).Build()
	tracker := utils.NewPendingLeaseTracker(10)
	r := &WorkloadClassReconciler{Client: c, Scheme: scheme, LeaseTracker: tracker, Recorder: events.NewFakeRecorder(10)}
	req := reconcile.Request{NamespacedName: types.NamespacedName{Name: "train-wc", Namespace: "default"}}

	// Full Reconcile() evaluates minInitialRunDurationDays per gang and requeues for gang1.
	res, err := r.Reconcile(t.Context(), req)
	if err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	if res.RequeueAfter <= 20*time.Hour || res.RequeueAfter > 24*time.Hour {
		t.Errorf("RequeueAfter = %v, want ~22h remaining for gang1-w1", res.RequeueAfter)
	}
	g1, _ := utils.PodGroupID(p1a, wc.Name, "")
	g2, _ := utils.PodGroupID(p2a, wc.Name, "")
	pdb1, pdb2 := &policyv1.PodDisruptionBudget{}, &policyv1.PodDisruptionBudget{}
	_ = c.Get(t.Context(), client.ObjectKey{Name: utils.GroupPDBName(wc.Name, g1), Namespace: "default"}, pdb1)
	_ = c.Get(t.Context(), client.ObjectKey{Name: utils.GroupPDBName(wc.Name, g2), Namespace: "default"}, pdb2)
	if utils.IsPDBOpen(pdb1) || *pdb1.Spec.UnhealthyPodEvictionPolicy != policyv1.IfHealthyBudget {
		t.Errorf("gang1 PDB should be closed + IfHealthyBudget")
	}
	if !utils.IsPDBOpen(pdb2) || *pdb2.Spec.UnhealthyPodEvictionPolicy != policyv1.AlwaysAllow {
		t.Errorf("gang2 PDB should be open + AlwaysAllow")
	}
	assertNoPodMatchedByMultiplePDBs(t, c)

	// Pending lease on gang1-w1 opens gang1's Group PDB with bypass-owner annotation.
	tracker.Enqueue(wc, p1b, workloadsv1.Subject{Kind: "User", Name: "system:cluster-autoscaler"})
	resLease, err := r.Reconcile(t.Context(), req)
	if err != nil || resLease.RequeueAfter <= 0 || resLease.RequeueAfter > utils.DefaultLeaseDuration {
		t.Fatalf("leased Reconcile() = (%v, %v)", resLease, err)
	}
	_ = c.Get(t.Context(), client.ObjectKey{Name: utils.GroupPDBName(wc.Name, g1), Namespace: "default"}, pdb1)
	if !utils.IsPDBOpen(pdb1) || pdb1.Annotations[utils.BypassOwner] != "user:system:cluster-autoscaler" {
		t.Errorf("gang1 PDB after lease not open/owned: %v", pdb1.Annotations)
	}

	// User PDB shadowing strips stale PodGroupLabel from shadowed gang Pod.
	userPDB := &policyv1.PodDisruptionBudget{
		ObjectMeta: metav1.ObjectMeta{Name: "user-gang1-w0", Namespace: "default"},
		Spec:       policyv1.PodDisruptionBudgetSpec{Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"custom": "yes"}}},
	}
	_ = c.Get(t.Context(), client.ObjectKeyFromObject(p1a), p1a)
	p1a.Labels["custom"] = "yes"
	_ = c.Update(t.Context(), p1a)
	_ = c.Create(t.Context(), userPDB)
	if _, err := r.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("Reconcile(userPDB shadow) err = %v", err)
	}
	gotP1a := &corev1.Pod{}
	_ = c.Get(t.Context(), client.ObjectKeyFromObject(p1a), gotP1a)
	if gotP1a.Labels[utils.PodGroupLabel] != "" {
		t.Errorf("expected stale %s label removed, got %q", utils.PodGroupLabel, gotP1a.Labels[utils.PodGroupLabel])
	}
	assertNoPodMatchedByMultiplePDBs(t, c)

	// Invalid WorkloadClass deletes orphaned gang2 Group PDB and opens active gang1 PDB.
	_ = c.Delete(t.Context(), p2a)
	_ = c.Delete(t.Context(), p2b)
	_ = c.Get(t.Context(), req.NamespacedName, wc)
	wc.Spec.DisruptionPolicy.MaxNonDisruptionDurationDays = 99
	_ = c.Update(t.Context(), wc)
	if _, err := r.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("Reconcile(invalid) err = %v", err)
	}
	if err := c.Get(t.Context(), client.ObjectKey{Name: utils.GroupPDBName(wc.Name, g2), Namespace: "default"}, &policyv1.PodDisruptionBudget{}); !errors.IsNotFound(err) {
		t.Errorf("expected orphaned gang2 Group PDB deleted when invalid, got err=%v", err)
	}
	if err := c.Get(t.Context(), client.ObjectKey{Name: utils.GroupPDBName(wc.Name, g1), Namespace: "default"}, pdb1); err != nil || !utils.IsPDBOpen(pdb1) {
		t.Errorf("expected active gang1 Group PDB open when invalid, err=%v", err)
	}
}

func TestReconcileGroupPDBTransitionsAndSplit(t *testing.T) {
	scheme := newTestScheme(t)
	oldTime := metav1.Time{Time: time.Now().UTC().Add(-72 * time.Hour)}
	guardrail := &workloadsv1.WorkloadClassGuardrail{
		ObjectMeta: metav1.ObjectMeta{Name: "g-1"},
		Spec: workloadsv1.WorkloadClassGuardrailSpec{
			Constraints: workloadsv1.Constraints{Disruption: workloadsv1.Disruption{MaxNonDisruptionDurationDays: 30}},
		},
	}
	wc := &workloadsv1.WorkloadClass{
		ObjectMeta: metav1.ObjectMeta{Name: "train-wc", Namespace: "default", UID: "wc-uid-1", CreationTimestamp: oldTime},
		Spec: workloadsv1.WorkloadClassSpec{
			PodSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"role": "training"}},
			DisruptionPolicy: workloadsv1.DisruptionPolicy{
				DisruptionUnit: workloadsv1.DisruptionUnitGroup, MaxNonDisruptionDurationDays: 14,
			},
		},
	}
	p := makeTestGangPod("g1-w0", "job-1", oldTime)
	g1, _ := utils.PodGroupID(p, wc.Name, "")
	g1PDBName := utils.GroupPDBName(wc.Name, g1)

	var ops []string
	c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&workloadsv1.WorkloadClass{}).
		WithObjects(&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "default"}}, guardrail, wc, p).
		WithInterceptorFuncs(interceptor.Funcs{
			Create: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
				if pdb, ok := obj.(*policyv1.PodDisruptionBudget); ok {
					ops = append(ops, "create:"+pdb.Name)
				}
				return cl.Create(ctx, obj, opts...)
			},
			Delete: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
				if pdb, ok := obj.(*policyv1.PodDisruptionBudget); ok {
					ops = append(ops, "delete:"+pdb.Name)
				}
				return cl.Delete(ctx, obj, opts...)
			},
		}).Build()
	r := &WorkloadClassReconciler{Client: c, Scheme: scheme, LeaseTracker: utils.NewPendingLeaseTracker(10)}
	req := reconcile.Request{NamespacedName: types.NamespacedName{Name: "train-wc", Namespace: "default"}}

	if _, err := r.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("initial Reconcile err = %v", err)
	}
	// Group -> Pod deletes Group PDB before creating Per-Pod PDB.
	_ = c.Get(t.Context(), req.NamespacedName, wc)
	wc.Spec.DisruptionPolicy.DisruptionUnit = workloadsv1.DisruptionUnitPod
	_ = c.Update(t.Context(), wc)
	ops = nil
	if _, err := r.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("Group->Pod Reconcile err = %v", err)
	}
	assertNoPodMatchedByMultiplePDBs(t, c)
	if len(ops) < 2 || ops[0] != "delete:"+g1PDBName || ops[1] != "create:workload-g1-w0" {
		t.Errorf("Group->Pod order = %v, want delete Group PDB before create Per-Pod PDB", ops)
	}
	// Pod -> Group deletes Per-Pod PDB before creating Group PDB.
	_ = c.Get(t.Context(), req.NamespacedName, wc)
	wc.Spec.DisruptionPolicy.DisruptionUnit = workloadsv1.DisruptionUnitGroup
	_ = c.Update(t.Context(), wc)
	ops = nil
	if _, err := r.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("Pod->Group Reconcile err = %v", err)
	}
	assertNoPodMatchedByMultiplePDBs(t, c)
	if len(ops) < 2 || ops[0] != "delete:workload-g1-w0" || ops[1] != "create:"+g1PDBName {
		t.Errorf("Pod->Group order = %v, want delete Per-Pod PDB before create Group PDB", ops)
	}

	// Same JobSet split across two WorkloadClasses gets distinct non-overlapping Group PDBs.
	for _, spec := range []struct{ wcName, role, podName string }{
		{"split-leader", "leader", "sp-l"},
		{"split-worker", "worker", "sp-w"},
	} {
		_ = c.Create(t.Context(), &workloadsv1.WorkloadClass{
			ObjectMeta: metav1.ObjectMeta{Name: spec.wcName, Namespace: "default", UID: types.UID("uid-" + spec.wcName)},
			Spec: workloadsv1.WorkloadClassSpec{
				PodSelector:      &metav1.LabelSelector{MatchLabels: map[string]string{"split": spec.role}},
				DisruptionPolicy: workloadsv1.DisruptionPolicy{DisruptionUnit: workloadsv1.DisruptionUnitGroup, MaxNonDisruptionDurationDays: 14},
			},
		})
		_ = c.Create(t.Context(), &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
			Name: spec.podName, Namespace: "default", UID: types.UID(spec.podName), CreationTimestamp: oldTime,
			Labels: map[string]string{"split": spec.role, "jobset.sigs.k8s.io/jobset-name": "shared-js"},
		}})
		if _, err := r.Reconcile(t.Context(), reconcile.Request{NamespacedName: types.NamespacedName{Name: spec.wcName, Namespace: "default"}}); err != nil {
			t.Fatalf("Reconcile(%s) err = %v", spec.wcName, err)
		}
	}
	assertNoPodMatchedByMultiplePDBs(t, c)
}
