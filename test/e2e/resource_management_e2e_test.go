//go:build e2e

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

package e2e

import (
	"encoding/json"
	"fmt"
	"os/exec"
	"slices"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	appsv1 "k8s.io/api/apps/v1"
	autoscalingv2 "k8s.io/api/autoscaling/v2"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	vpav1 "k8s.io/autoscaler/vertical-pod-autoscaler/pkg/apis/autoscaling.k8s.io/v1"
	"k8s.io/utils/ptr"

	workloadsv1 "github.com/gke-labs/workload-class/api/v1"
	"github.com/gke-labs/workload-class/test/utils"
)

// These specs exercise resource management end to end on a Kind cluster with metrics-server and the
// VerticalPodAutoscaler installed:
//
//   - The controller creates a HorizontalPodAutoscaler and a VerticalPodAutoscaler for each governed Deployment.
//   - The HorizontalPodAutoscaler scales a Deployment that burns CPU.
//   - In Recommend mode, the VerticalPodAutoscaler writes recommendations without changing Pods.
//   - In Auto mode with the InPlacePreferred strategy, the VerticalPodAutoscaler resizes running Pods in place.
//   - An eviction by the VerticalPodAutoscaler updater is blocked outside a disruption window.
//
// The VerticalPodAutoscaler is installed before the controller is deployed, because the controller detects it at
// startup. The workloads are created up front, so the specs that wait for metrics and recommendations overlap.
//
// Object names and labels are hardcoded (rather than built with the controller's helpers) so that these tests
// assert the external contract.
const (
	rmNS        = "resource-management-e2e"
	rmGuardrail = "resource-management-e2e"

	// rmLoad burns CPU. Its WorkloadClass autoscales on CPU utilization and rightsizes in Recommend mode.
	rmLoad = "load"
	// rmResize is created before its WorkloadClass, which rightsizes memory in Auto mode with InPlacePreferred.
	rmResize = "resize"
	// rmBlocked is governed by a WorkloadClass whose disruption window is closed.
	rmBlocked = "blocked"

	rmBusyboxImage = "registry.k8s.io/e2e-test-images/busybox:1.37.0-1"
	rmVPAUpdater   = "system:serviceaccount:kube-system:vpa-updater"

	// rmInitialMemory is the memory request of every Pod at creation.
	rmInitialMemory = "32Mi"
	// rmResizeMinMemory is the rightsizing floor of rmResize, above rmInitialMemory.
	rmResizeMinMemory = "96Mi"
)

var _ = Describe("Resource Management", Ordered, func() {
	// initialResizePods holds the UIDs of the rmResize Pods created before their WorkloadClass. Comparing UIDs, rather
	// than creation timestamps, which only have a 1-second granularity, tells them apart from recreated Pods.
	var initialResizePods []types.UID

	BeforeAll(func() {
		By("installing metrics-server")
		Expect(utils.InstallMetricsServer()).To(Succeed(), "Failed to install metrics-server")

		By("installing the VerticalPodAutoscaler, before the controller so that it is detected at startup")
		Expect(utils.InstallVPA()).To(Succeed(), "Failed to install the VerticalPodAutoscaler")

		By("creating manager namespace")
		_, err := utils.Run(exec.Command("kubectl", "create", "ns", namespace))
		Expect(err).NotTo(HaveOccurred(), "Failed to create namespace")

		By("labeling the namespace to enforce the restricted security policy")
		_, err = utils.Run(exec.Command("kubectl", "label", "--overwrite", "ns", namespace,
			"pod-security.kubernetes.io/enforce=restricted"))
		Expect(err).NotTo(HaveOccurred())

		By("installing CRDs")
		_, err = utils.Run(exec.Command("make", "install"))
		Expect(err).NotTo(HaveOccurred(), "Failed to install CRDs")

		By("deploying the controller-manager")
		_, err = utils.Run(exec.Command("make", "deploy", fmt.Sprintf("IMG=%s", managerImage)))
		Expect(err).NotTo(HaveOccurred(), "Failed to deploy the controller-manager")

		By("creating the test namespace")
		// A previous run's namespace may still be terminating; retry until it can be created.
		Eventually(func() error {
			_, err := utils.Run(exec.Command("kubectl", "create", "ns", rmNS))
			return err
		}, 3*time.Minute, 5*time.Second).Should(Succeed())

		By("applying the guardrail (retrying until the guardrail webhook is ready)")
		Eventually(func() error { return applyObject(rmGuardrailObject()) }, 3*time.Minute, 5*time.Second).Should(Succeed())
	})

	AfterAll(func() {
		By("cleaning up test resources")
		_, _ = utils.Run(exec.Command("kubectl", "delete", "ns", rmNS, "--ignore-not-found"))
		_, _ = utils.Run(exec.Command("kubectl", "delete", "workloadclassguardrail", rmGuardrail, "--ignore-not-found"))

		By("undeploying the controller-manager")
		_, _ = utils.Run(exec.Command("make", "undeploy"))

		By("uninstalling CRDs")
		_, _ = utils.Run(exec.Command("make", "uninstall"))

		By("removing manager namespace")
		_, _ = utils.Run(exec.Command("kubectl", "delete", "ns", namespace, "--ignore-not-found"))

		By("uninstalling the VerticalPodAutoscaler and metrics-server")
		utils.UninstallVPA()
		utils.UninstallMetricsServer()
	})

	AfterEach(func() {
		if !CurrentSpecReport().Failed() {
			return
		}
		for _, args := range [][]string{
			{"logs", "-n", namespace, "-l", "control-plane=controller-manager", "--tail=300"},
			{"get", "workloadclass,deployments,pods,hpa,vpa,pdb", "-n", rmNS, "-o", "wide"},
			{"describe", "workloadclass,hpa,vpa", "-n", rmNS},
			{"get", "--raw", "/apis/metrics.k8s.io/v1beta1/namespaces/" + rmNS + "/pods"},
			{"logs", "-n", "kube-system", "deployment/vpa-recommender", "--tail=100"},
			{"logs", "-n", "kube-system", "deployment/vpa-updater", "--tail=100"},
			{"logs", "-n", "kube-system", "deployment/vpa-admission-controller", "--tail=50"},
		} {
			if out, err := utils.Run(exec.Command("kubectl", args...)); err == nil {
				_, _ = fmt.Fprintf(GinkgoWriter, "kubectl %v:\n%s\n", args, out)
			}
		}
	})

	SetDefaultEventuallyTimeout(2 * time.Minute)
	SetDefaultEventuallyPollingInterval(2 * time.Second)

	It("creates a HorizontalPodAutoscaler and a VerticalPodAutoscaler for each governed Deployment", func() {
		By("creating a WorkloadClass that autoscales on CPU utilization and rightsizes in Recommend mode")
		Expect(applyObject(rmWorkloadClass(rmLoad, workloadsv1.DisruptionPolicy{}, &workloadsv1.ResourceManagement{
			Autoscaling: &workloadsv1.Autoscaling{
				Replicas: workloadsv1.ReplicaBounds{Min: ptr.To[int32](1), Max: 3},
				Metrics: []autoscalingv2.MetricSpec{{
					Type: autoscalingv2.ResourceMetricSourceType,
					Resource: &autoscalingv2.ResourceMetricSource{
						Name: corev1.ResourceCPU,
						Target: autoscalingv2.MetricTarget{
							Type:               autoscalingv2.UtilizationMetricType,
							AverageUtilization: ptr.To[int32](50),
						},
					},
				}},
				Profile: workloadsv1.AutoscalingProfileResponsive,
			},
			Rightsizing: &workloadsv1.Rightsizing{Mode: workloadsv1.RightsizingModeRecommend},
		}))).To(Succeed())
		expectResourceManagementValidated(rmLoad)

		By("creating a Deployment that burns CPU")
		Expect(applyObject(rmDeployment(rmLoad, 1, corev1.Container{
			Name:    "load",
			Image:   rmBusyboxImage,
			Command: []string{"sh", "-c", "while true; do :; done"},
			Resources: corev1.ResourceRequirements{
				Requests: rmResources("50m", rmInitialMemory),
				Limits:   corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("100m")},
			},
		}))).To(Succeed())

		By("creating a Deployment before its WorkloadClass, so that its Pods start with their own requests")
		Expect(applyObject(rmDeployment(rmResize, 2, rmPauseContainer()))).To(Succeed())
		Eventually(func(g Gomega) {
			pods := rmRunningPods(g, rmResize)
			g.Expect(pods).To(HaveLen(2))
			initialResizePods = nil
			for _, pod := range pods {
				initialResizePods = append(initialResizePods, pod.UID)
			}
		}).Should(Succeed())

		By("creating a WorkloadClass that rightsizes memory in Auto mode with the InPlacePreferred strategy")
		Expect(applyObject(rmWorkloadClass(rmResize, workloadsv1.DisruptionPolicy{}, &workloadsv1.ResourceManagement{
			Rightsizing: &workloadsv1.Rightsizing{
				Mode:           workloadsv1.RightsizingModeAuto,
				UpdateStrategy: workloadsv1.RightsizingUpdateStrategyInPlacePreferred,
				Resources:      []workloadsv1.RightsizedResource{workloadsv1.RightsizedResourceMemory},
				Bounds: &workloadsv1.ContainerBounds{
					Min: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse(rmResizeMinMemory)},
				},
			},
		}))).To(Succeed())
		expectResourceManagementValidated(rmResize)

		By("verifying the HorizontalPodAutoscaler of the CPU-burning Deployment")
		Eventually(func(g Gomega) {
			hpa := &autoscalingv2.HorizontalPodAutoscaler{}
			rmGet(g, "hpa", "wc-deployment-"+rmLoad, hpa)
			g.Expect(hpa.Labels).To(HaveKeyWithValue("workloads.gke.io/managed-by", "workload-class"))
			g.Expect(hpa.Labels).To(HaveKeyWithValue("workloads.gke.io/workload-class", rmLoad))
			g.Expect(hpa.Spec.ScaleTargetRef).To(Equal(autoscalingv2.CrossVersionObjectReference{
				APIVersion: "apps/v1", Kind: "Deployment", Name: rmLoad,
			}))
			g.Expect(hpa.Spec.MinReplicas).To(HaveValue(Equal(int32(1))))
			g.Expect(hpa.Spec.MaxReplicas).To(Equal(int32(3)))
			g.Expect(rmControllerKind(hpa.OwnerReferences)).To(Equal("Deployment"))
		}).Should(Succeed())

		By("verifying that the VerticalPodAutoscaler leaves CPU, which the HorizontalPodAutoscaler scales on, to the HPA")
		Eventually(func(g Gomega) {
			vpa := rmManagedVPA(g, rmLoad)
			g.Expect(vpa.Spec.UpdatePolicy.UpdateMode).To(HaveValue(Equal(vpav1.UpdateModeOff)))
			g.Expect(vpa.Spec.ResourcePolicy.ContainerPolicies[0].ControlledResources).To(
				HaveValue(Equal([]corev1.ResourceName{corev1.ResourceMemory})))
		}).Should(Succeed())

		By("verifying the VerticalPodAutoscaler in InPlaceOrRecreate mode, and that no HPA is created without autoscaling")
		Eventually(func(g Gomega) {
			vpa := rmManagedVPA(g, rmResize)
			g.Expect(vpa.Spec.UpdatePolicy.UpdateMode).To(HaveValue(Equal(vpav1.UpdateModeInPlaceOrRecreate)))
			g.Expect(vpa.Spec.ResourcePolicy.ContainerPolicies[0].MinAllowed.Memory().String()).To(Equal(rmResizeMinMemory))
		}).Should(Succeed())
		_, err := kubectlJSON(nil, "get", "hpa", "wc-deployment-"+rmResize, "-n", rmNS)
		Expect(err).To(HaveOccurred())
	})

	It("scales the CPU-burning Deployment out with the HorizontalPodAutoscaler", func() {
		Eventually(func(g Gomega) {
			deployment := &appsv1.Deployment{}
			rmGet(g, "deployment", rmLoad, deployment)
			g.Expect(deployment.Spec.Replicas).To(HaveValue(BeNumerically(">=", 2)))
		}, 8*time.Minute, 10*time.Second).Should(Succeed())
	})

	It("writes recommendations without changing Pods in Recommend mode", func() {
		Eventually(func(g Gomega) {
			vpa := rmManagedVPA(g, rmLoad)
			g.Expect(vpa.Status.Recommendation).NotTo(BeNil())
			g.Expect(vpa.Status.Recommendation.ContainerRecommendations).NotTo(BeEmpty())
			g.Expect(vpa.Status.Recommendation.ContainerRecommendations[0].Target.Memory().IsZero()).To(BeFalse())
		}, 8*time.Minute, 10*time.Second).Should(Succeed())

		Eventually(func(g Gomega) {
			pods := rmRunningPods(g, rmLoad)
			g.Expect(pods).NotTo(BeEmpty())
			for _, pod := range pods {
				g.Expect(pod.Spec.Containers[0].Resources.Requests.Memory().String()).To(Equal(rmInitialMemory),
					"Pod %s was resized in Recommend mode", pod.Name)
			}
		}).Should(Succeed())
	})

	It("resizes running Pods in place in Auto mode with the InPlacePreferred strategy", func() {
		minMemory := resource.MustParse(rmResizeMinMemory)
		Eventually(func(g Gomega) {
			pods := rmRunningPods(g, rmResize)
			var resized []string
			for _, pod := range pods {
				// The initial Pods were created before the WorkloadClass with rmInitialMemory, so an initial Pod
				// with at least rmResizeMinMemory that never restarted was resized in place rather than recreated.
				if pod.Spec.Containers[0].Resources.Requests.Memory().Cmp(minMemory) >= 0 &&
					slices.Contains(initialResizePods, pod.UID) && !rmRestarted(pod) {
					resized = append(resized, pod.Name)
				}
			}
			g.Expect(resized).NotTo(BeEmpty(), "no Pod created before the WorkloadClass was resized in place")
		}, 10*time.Minute, 10*time.Second).Should(Succeed())
	})

	It("blocks evictions by the VerticalPodAutoscaler updater outside of a disruption window", func() {
		notToday := time.Now().UTC().AddDate(0, 0, 2).Weekday().String()
		By("creating a WorkloadClass whose disruption window is closed, and that rightsizes with Recreate")
		Expect(applyObject(rmWorkloadClass(rmBlocked, workloadsv1.DisruptionPolicy{
			AllowedDisruptionWindows: []workloadsv1.DisruptionWindow{{
				Name: "e2e-window", DaysOfWeek: []string{notToday}, StartTime: "00:00", EndTime: "23:59", TimeZone: "Etc/UTC",
			}},
			MaxNonDisruptionDurationDays: 10,
		}, &workloadsv1.ResourceManagement{
			Rightsizing: &workloadsv1.Rightsizing{
				Mode:           workloadsv1.RightsizingModeAuto,
				UpdateStrategy: workloadsv1.RightsizingUpdateStrategyRecreate,
			},
		}))).To(Succeed())
		Expect(applyObject(rmDeployment(rmBlocked, 2, rmPauseContainer()))).To(Succeed())

		By("waiting for the VerticalPodAutoscaler in Recreate mode and a closed Per-Pod PDB")
		Eventually(func(g Gomega) {
			vpa := rmManagedVPA(g, rmBlocked)
			g.Expect(vpa.Spec.UpdatePolicy.UpdateMode).To(HaveValue(Equal(vpav1.UpdateModeRecreate)))
		}).Should(Succeed())
		var pod string
		Eventually(func(g Gomega) {
			pods := rmRunningPods(g, rmBlocked)
			g.Expect(pods).NotTo(BeEmpty())
			pod = pods[0].Name
			pdb := &policyv1.PodDisruptionBudget{}
			rmGet(g, "pdb", "workload-"+pod, pdb)
			g.Expect(pdb.Spec.MaxUnavailable).NotTo(BeNil())
			g.Expect(pdb.Spec.MaxUnavailable.String()).To(Equal("0"))
		}).Should(Succeed())

		By("evicting the Pod as the VerticalPodAutoscaler updater")
		eviction, err := json.Marshal(&policyv1.Eviction{
			TypeMeta:   metav1.TypeMeta{APIVersion: "policy/v1", Kind: "Eviction"},
			ObjectMeta: metav1.ObjectMeta{Name: pod, Namespace: rmNS},
		})
		Expect(err).NotTo(HaveOccurred())
		url := fmt.Sprintf("/api/v1/namespaces/%s/pods/%s/eviction", rmNS, pod)
		_, err = kubectlJSON(eviction, "create", "--raw", url, "-f", "-", "--as="+rmVPAUpdater)
		Expect(err).To(MatchError(ContainSubstring("Eviction blocked")), "the disruption webhook should deny the eviction")
		_, err = kubectlJSON(nil, "get", "pod", pod, "-n", rmNS)
		Expect(err).NotTo(HaveOccurred(), "the Pod should not have been evicted")
	})
})

// rmGuardrailObject returns a guardrail whose resourceManagement constraints the WorkloadClasses comply with.
func rmGuardrailObject() *workloadsv1.WorkloadClassGuardrail {
	return &workloadsv1.WorkloadClassGuardrail{
		TypeMeta:   metav1.TypeMeta{APIVersion: workloadsv1.GroupVersion.String(), Kind: "WorkloadClassGuardrail"},
		ObjectMeta: metav1.ObjectMeta{Name: rmGuardrail},
		Spec: workloadsv1.WorkloadClassGuardrailSpec{
			Constraints: workloadsv1.Constraints{
				Disruption: workloadsv1.Disruption{MaxNonDisruptionDurationDays: 30},
				ResourceManagement: &workloadsv1.ResourceManagementConstraints{
					MaxReplicas:        ptr.To[int32](10),
					AllowedMetricTypes: []autoscalingv2.MetricSourceType{autoscalingv2.ResourceMetricSourceType},
					ContainerBounds: &workloadsv1.ContainerBounds{
						Max: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("4Gi")},
					},
				},
			},
		},
	}
}

// rmWorkloadClass returns a WorkloadClass named after the app it governs (app=<name>).
func rmWorkloadClass(
	name string, disruption workloadsv1.DisruptionPolicy, rm *workloadsv1.ResourceManagement,
) *workloadsv1.WorkloadClass {
	if disruption.MaxNonDisruptionDurationDays == 0 {
		disruption.MaxNonDisruptionDurationDays = 10
	}
	return &workloadsv1.WorkloadClass{
		TypeMeta:   metav1.TypeMeta{APIVersion: workloadsv1.GroupVersion.String(), Kind: "WorkloadClass"},
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: rmNS},
		Spec: workloadsv1.WorkloadClassSpec{
			PodSelector:        &metav1.LabelSelector{MatchLabels: map[string]string{"app": name}},
			DisruptionPolicy:   disruption,
			ResourceManagement: rm,
		},
	}
}

// rmDeployment returns a Deployment labeled app=<name> that runs the container.
func rmDeployment(name string, replicas int32, container corev1.Container) *appsv1.Deployment {
	return &appsv1.Deployment{
		TypeMeta:   metav1.TypeMeta{APIVersion: "apps/v1", Kind: "Deployment"},
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: rmNS},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": name}},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": name}},
				Spec: corev1.PodSpec{
					TerminationGracePeriodSeconds: ptr.To[int64](0),
					Containers:                    []corev1.Container{container},
				},
			},
		},
	}
}

func rmPauseContainer() corev1.Container {
	return corev1.Container{
		Name:      "pause",
		Image:     pauseImage,
		Resources: corev1.ResourceRequirements{Requests: rmResources("10m", rmInitialMemory)},
	}
}

// rmResources returns CPU and memory requests or limits.
func rmResources(cpu, memory string) corev1.ResourceList {
	return corev1.ResourceList{
		corev1.ResourceCPU:    resource.MustParse(cpu),
		corev1.ResourceMemory: resource.MustParse(memory),
	}
}

// rmManagedVPA reads the managed VerticalPodAutoscaler of the Deployment, and checks that it has an update policy and
// container policies, so that callers can read them.
func rmManagedVPA(g Gomega, deployment string) *vpav1.VerticalPodAutoscaler {
	vpa := &vpav1.VerticalPodAutoscaler{}
	rmGet(g, "vpa", "wc-deployment-"+deployment, vpa)
	g.Expect(vpa.Spec.UpdatePolicy).NotTo(BeNil())
	g.Expect(vpa.Spec.ResourcePolicy).NotTo(BeNil())
	g.Expect(vpa.Spec.ResourcePolicy.ContainerPolicies).NotTo(BeEmpty())
	return vpa
}

// rmGet reads an object in rmNS into obj.
func rmGet(g Gomega, kind, name string, obj any) {
	out, err := kubectlJSON(nil, "get", kind, name, "-n", rmNS, "-o", "json")
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(json.Unmarshal(out, obj)).To(Succeed())
}

// rmRunningPods returns the running, non-terminating Pods labeled app=<app> in rmNS.
func rmRunningPods(g Gomega, app string) []corev1.Pod {
	out, err := kubectlJSON(nil, "get", "pods", "-n", rmNS, "-l", "app="+app, "-o", "json")
	g.Expect(err).NotTo(HaveOccurred())
	list := &corev1.PodList{}
	g.Expect(json.Unmarshal(out, list)).To(Succeed())
	return slices.DeleteFunc(list.Items, func(p corev1.Pod) bool {
		return p.DeletionTimestamp != nil || p.Status.Phase != corev1.PodRunning
	})
}

// rmRestarted reports whether any container of the Pod restarted.
func rmRestarted(pod corev1.Pod) bool {
	return slices.ContainsFunc(pod.Status.ContainerStatuses, func(s corev1.ContainerStatus) bool {
		return s.RestartCount > 0
	})
}

// expectResourceManagementValidated waits until the WorkloadClass has a current, passing
// ResourceManagementValidated condition.
func expectResourceManagementValidated(name string) {
	GinkgoHelper()
	Eventually(func(g Gomega) {
		wc := &workloadsv1.WorkloadClass{}
		rmGet(g, "workloadclass", name, wc)
		cond := meta.FindStatusCondition(wc.Status.Conditions, "ResourceManagementValidated")
		g.Expect(cond).NotTo(BeNil())
		g.Expect(cond.Status).To(Equal(metav1.ConditionTrue), "message: %s", cond.Message)
		g.Expect(cond.ObservedGeneration).To(Equal(wc.Generation))
		g.Expect(cond.Message).NotTo(ContainSubstring("VPA is not installed"))
	}).Should(Succeed())
}

// rmControllerKind returns the kind of the controller owner, or "" if there is none.
func rmControllerKind(refs []metav1.OwnerReference) string {
	for _, ref := range refs {
		if ref.Controller != nil && *ref.Controller {
			return ref.Kind
		}
	}
	return ""
}
