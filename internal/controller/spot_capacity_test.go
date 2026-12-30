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

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/event"

	"github.com/gke-labs/workload-class/internal/utils"
	workloadsv1alpha1 "sigs.k8s.io/workload-class/api/v1alpha1"
)

func newSpotCapacityScheme() *runtime.Scheme {
	scheme := runtime.NewScheme()
	utilruntime.Must(corev1.AddToScheme(scheme))
	utilruntime.Must(workloadsv1alpha1.AddToScheme(scheme))
	return scheme
}

func autoscalerStatusConfigMap(status string) *corev1.ConfigMap {
	return &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: ClusterAutoscalerStatusName, Namespace: ClusterAutoscalerStatusNamespace},
		Data:       map[string]string{"status": status},
	}
}

func spotNode(name string, ready, unschedulable bool) *corev1.Node {
	status := corev1.ConditionFalse
	if ready {
		status = corev1.ConditionTrue
	}
	return &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{utils.SpotLabelKey: utils.SpotLabelValue}},
		Spec:       corev1.NodeSpec{Unschedulable: unschedulable},
		Status:     corev1.NodeStatus{Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: status}}},
	}
}

func TestCheckSpotCapacity(t *testing.T) {
	// poolNode returns a Ready node in the given GKE node pool.
	poolNode := func(name, pool string, spot bool) *corev1.Node {
		n := spotNode(name, true, false)
		n.Labels = map[string]string{gkeNodePoolLabelKey: pool}
		if spot {
			n.Labels[utils.SpotLabelKey] = utils.SpotLabelValue
		}
		return n
	}
	testCases := []struct {
		name    string
		objects []client.Object
		want    bool
	}{
		{
			name: "Spot node group in Backoff (ZONE_RESOURCE_POOL_EXHAUSTED) returns false",
			objects: []client.Object{autoscalerStatusConfigMap(`
nodeGroups:
- name: gke-cluster-spot-pool-1234-grp
  health:
    status: Healthy
  scaleUp:
    status: Backoff
    backoffInfo:
      errorCode: ZONE_RESOURCE_POOL_EXHAUSTED
      errorMessage: "Zone resource pool exhausted"
`)},
			want: false,
		},
		{
			name: "Spot node group out of Backoff and Healthy returns true",
			objects: []client.Object{autoscalerStatusConfigMap(`
nodeGroups:
- name: gke-cluster-spot-pool-1234-grp
  health:
    status: Healthy
  scaleUp:
    status: NoActivity
`)},
			want: true,
		},
		{
			name: "Multiple Spot node groups with one in Backoff and one Healthy returns true",
			objects: []client.Object{autoscalerStatusConfigMap(`
nodeGroups:
- name: gke-cluster-spot-pool-zone-a-grp
  health:
    status: Healthy
  scaleUp:
    status: Backoff
    backoffInfo:
      errorCode: ZONE_RESOURCE_POOL_EXHAUSTED
- name: gke-cluster-spot-pool-zone-b-grp
  health:
    status: Healthy
  scaleUp:
    status: NoActivity
`)},
			want: true,
		},
		{
			name: "Spot node group with a backoff error code but no Backoff status returns false",
			objects: []client.Object{autoscalerStatusConfigMap(`
nodeGroups:
- name: gke-cluster-spot-pool-1234-grp
  health:
    status: Healthy
  scaleUp:
    status: NoActivity
    backoffInfo:
      errorCode: QUOTA_EXCEEDED
`)},
			want: false,
		},
		{
			name: "Spot node group with Unhealthy status returns false",
			objects: []client.Object{autoscalerStatusConfigMap(`
nodeGroups:
- name: gke-cluster-spot-pool-1234-grp
  health:
    status: Unhealthy
  scaleUp:
    status: NoActivity
`)},
			want: false,
		},
		{
			name: "Unavailable Spot node group takes precedence over Ready Spot nodes",
			objects: []client.Object{
				autoscalerStatusConfigMap(`
nodeGroups:
- name: gke-cluster-spot-pool-1234-grp
  health:
    status: Unhealthy
`),
				spotNode("spot-node-1", true, false),
			},
			want: false,
		},
		{
			name: "Falls back to Ready Spot node when ConfigMap has no Spot node groups",
			objects: []client.Object{
				autoscalerStatusConfigMap(`
nodeGroups:
- name: gke-cluster-default-pool-1234-grp
  health:
    status: Healthy
  scaleUp:
    status: NoActivity
`),
				spotNode("spot-node-1", true, false),
			},
			want: true,
		},
		{
			name: "Falls back to Ready Spot node when ConfigMap status is unparsable",
			objects: []client.Object{
				autoscalerStatusConfigMap("nodeGroups: [this is: not valid"),
				spotNode("spot-node-1", true, false),
			},
			want: true,
		},
		{
			name: "Falls back to Ready Spot node when ConfigMap status is empty",
			objects: []client.Object{
				autoscalerStatusConfigMap(""),
				spotNode("spot-node-1", true, false),
			},
			want: true,
		},
		{
			name:    "ConfigMap missing and Spot node NotReady returns false",
			objects: []client.Object{spotNode("spot-node-not-ready", false, false)},
			want:    false,
		},
		{
			name:    "ConfigMap missing and Spot node unschedulable returns false",
			objects: []client.Object{spotNode("spot-node-cordoned", true, true)},
			want:    false,
		},
		{
			name: "ConfigMap missing and no Spot nodes returns false",
			want: false,
		},
		{
			name: "Full instance group URLs: a project ID containing spot does not make On-Demand pools look like Spot",
			objects: []client.Object{autoscalerStatusConfigMap(`
nodeGroups:
- name: https://www.googleapis.com/compute/v1/projects/my-spot-project/zones/us-central1-a/instanceGroups/gke-prod-default-pool-1a2b3c4d-grp
  health:
    status: Healthy
  scaleUp:
    status: NoActivity
- name: https://www.googleapis.com/compute/v1/projects/my-spot-project/zones/us-central1-a/instanceGroups/gke-prod-spot-pool-5e6f7a8b-grp
  health:
    status: Healthy
  scaleUp:
    status: Backoff
    backoffInfo:
      errorCode: ZONE_RESOURCE_POOL_EXHAUSTED
`)},
			want: false,
		},
		{
			name: "Cluster name containing spot: known On-Demand pools are excluded via their Nodes",
			objects: []client.Object{
				autoscalerStatusConfigMap(`
nodeGroups:
- name: https://www.googleapis.com/compute/v1/projects/p/zones/us-central1-a/instanceGroups/gke-spotcluster-default-pool-1a2b3c4d-grp
  health:
    status: Healthy
  scaleUp:
    status: NoActivity
- name: https://www.googleapis.com/compute/v1/projects/p/zones/us-central1-a/instanceGroups/gke-spotcluster-batch-5e6f7a8b-grp
  health:
    status: Healthy
  scaleUp:
    status: Backoff
    backoffInfo:
      errorCode: ZONE_RESOURCE_POOL_EXHAUSTED
`),
				poolNode("od-node", "default-pool", false),
				poolNode("spot-node", "batch", true),
			},
			want: false,
		},
		{
			name: "Cluster name containing spot: a Spot pool scaled to zero is still found after the cluster prefix",
			objects: []client.Object{
				autoscalerStatusConfigMap(`
nodeGroups:
- name: gke-spotcluster-default-pool-1a2b3c4d-grp
  health:
    status: Healthy
  scaleUp:
    status: NoActivity
- name: gke-spotcluster-spot-pool-5e6f7a8b-grp
  health:
    status: Healthy
  scaleUp:
    status: Backoff
    backoffInfo:
      errorCode: ZONE_RESOURCE_POOL_EXHAUSTED
`),
				poolNode("od-node", "default-pool", false),
			},
			want: false,
		},
		{
			name: "The longest matching node pool wins",
			objects: []client.Object{
				autoscalerStatusConfigMap(`
nodeGroups:
- name: gke-prod-spot-pool-5e6f7a8b-grp
  health:
    status: Healthy
  scaleUp:
    status: NoActivity
`),
				poolNode("od-node", "pool", false),
				poolNode("spot-node", "spot-pool", true),
			},
			want: true,
		},
		{
			name: "ConfigMap missing and Spot node being deleted returns false",
			objects: []client.Object{func() *corev1.Node {
				n := spotNode("spot-node-deleting", true, false)
				now := metav1.Now()
				n.DeletionTimestamp = &now
				n.Finalizers = []string{"test/keep"}
				return n
			}()},
			want: false,
		},
		{
			name: "ConfigMap missing and Spot node being scaled down by the cluster autoscaler returns false",
			objects: []client.Object{func() *corev1.Node {
				n := spotNode("spot-node-scaling-down", true, false)
				n.Spec.Taints = []corev1.Taint{{Key: toBeDeletedByClusterAutoscalerTaint, Effect: corev1.TaintEffectNoSchedule}}
				return n
			}()},
			want: false,
		},
	}

	scheme := newSpotCapacityScheme()
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			r := &GKESpotPlacementReconciler{
				Client: fake.NewClientBuilder().WithScheme(scheme).WithObjects(tc.objects...).Build(),
				Scheme: scheme,
			}

			got, err := r.checkSpotCapacity(context.Background())
			if err != nil {
				t.Fatalf("checkSpotCapacity() unexpected error: %v", err)
			}
			if got != tc.want {
				t.Errorf("checkSpotCapacity() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestFindWorkloadClassesForClusterAutoscalerStatus(t *testing.T) {
	scheme := newSpotCapacityScheme()

	spotWC := makeWC("spot-wc", metav1.Now())
	spotWC.Spec.InfrastructureProfileRef = gkePolicyRef()
	spotWC.Spec.CapacityStrategy = &workloadsv1alpha1.CapacityStrategy{Action: workloadsv1alpha1.FallbackActionFallbackToOnDemand}
	failWC := makeWC("fail-wc", metav1.Now())
	failWC.Spec.CapacityStrategy = &workloadsv1alpha1.CapacityStrategy{Action: workloadsv1alpha1.FallbackActionFail}
	onDemandWC := makeWC("on-demand-wc", metav1.Now())
	onDemandWC.Spec.CapacityStrategy = &workloadsv1alpha1.CapacityStrategy{Type: workloadsv1alpha1.SpotPlacementTypeOnDemand}
	noStrategyWC := makeWC("no-strategy-wc", metav1.Now())
	otherPluginWC := makeWC("other-plugin-wc", metav1.Now())
	otherPluginWC.Spec.CapacityStrategy = &workloadsv1alpha1.CapacityStrategy{Action: workloadsv1alpha1.FallbackActionFallbackToOnDemand}
	otherPluginWC.Spec.InfrastructureProfileRef = &workloadsv1alpha1.InfrastructureProfileReference{Kind: "KarpenterSpotPolicy", Name: "k"}

	r := &GKESpotPlacementReconciler{
		Client: fake.NewClientBuilder().WithScheme(scheme).WithObjects(spotWC, failWC, onDemandWC, noStrategyWC, otherPluginWC).Build(),
		Scheme: scheme,
	}

	reqs := r.findWorkloadClassesForClusterAutoscalerStatus(context.Background(), autoscalerStatusConfigMap(""))
	if len(reqs) != 1 || reqs[0].Name != spotWC.Name || reqs[0].Namespace != spotWC.Namespace {
		t.Errorf("expected a single reconcile request for %s/%s, got %v", spotWC.Namespace, spotWC.Name, reqs)
	}

	otherCM := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "other-cm", Namespace: "default"}}
	if reqs := r.findWorkloadClassesForClusterAutoscalerStatus(context.Background(), otherCM); len(reqs) != 0 {
		t.Errorf("expected 0 reconcile requests for unrelated ConfigMap, got %d", len(reqs))
	}

	sameNameOtherNS := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: ClusterAutoscalerStatusName, Namespace: "default"}}
	if reqs := r.findWorkloadClassesForClusterAutoscalerStatus(context.Background(), sameNameOtherNS); len(reqs) != 0 {
		t.Errorf("expected 0 reconcile requests for %s in another namespace, got %d", ClusterAutoscalerStatusName, len(reqs))
	}

	if reqs := r.findWorkloadClassesForClusterAutoscalerStatus(context.Background(), nil); len(reqs) != 0 {
		t.Errorf("expected 0 reconcile requests for nil object, got %d", len(reqs))
	}
}

func TestFindWorkloadClassesForSpotNode(t *testing.T) {
	scheme := newSpotCapacityScheme()

	spotWC := makeWC("spot-wc", metav1.Now())
	spotWC.Spec.InfrastructureProfileRef = gkePolicyRef()
	spotWC.Spec.CapacityStrategy = &workloadsv1alpha1.CapacityStrategy{Action: workloadsv1alpha1.FallbackActionFallbackToOnDemand}
	failWC := makeWC("fail-wc", metav1.Now())
	failWC.Spec.CapacityStrategy = &workloadsv1alpha1.CapacityStrategy{Action: workloadsv1alpha1.FallbackActionFail}
	onDemandWC := makeWC("on-demand-wc", metav1.Now())
	onDemandWC.Spec.CapacityStrategy = &workloadsv1alpha1.CapacityStrategy{Type: workloadsv1alpha1.SpotPlacementTypeOnDemand}

	r := &GKESpotPlacementReconciler{
		Client: fake.NewClientBuilder().WithScheme(scheme).WithObjects(spotWC, failWC, onDemandWC).Build(),
		Scheme: scheme,
	}

	if reqs := r.findWorkloadClassesForSpotNode(context.Background(), spotNode("spot-1", true, false)); len(reqs) != 1 || reqs[0].Name != spotWC.Name {
		t.Errorf("expected a single reconcile request for %s, got %v", spotWC.Name, reqs)
	}
	onDemandNode := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "od-1"}}
	if reqs := r.findWorkloadClassesForSpotNode(context.Background(), onDemandNode); len(reqs) != 0 {
		t.Errorf("expected 0 reconcile requests for non-Spot node, got %d", len(reqs))
	}
	if reqs := r.findWorkloadClassesForSpotNode(context.Background(), nil); len(reqs) != 0 {
		t.Errorf("expected 0 reconcile requests for nil object, got %d", len(reqs))
	}
}

func TestSpotNodeReadinessPredicate(t *testing.T) {
	p := spotNodeReadinessPredicate()
	readySpot := spotNode("spot-1", true, false)
	notReadySpot := spotNode("spot-1", false, false)
	cordonedSpot := spotNode("spot-1", true, true)
	readyOnDemand := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "od-1"},
		Status:     corev1.NodeStatus{Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}},
	}

	if !p.Create(event.CreateEvent{Object: readySpot}) || !p.Delete(event.DeleteEvent{Object: readySpot}) {
		t.Errorf("expected create/delete of a Ready Spot node to pass")
	}
	if p.Create(event.CreateEvent{Object: notReadySpot}) || p.Create(event.CreateEvent{Object: cordonedSpot}) || p.Create(event.CreateEvent{Object: readyOnDemand}) {
		t.Errorf("expected create of non-Ready, cordoned, or non-Spot nodes to be filtered")
	}

	updateCases := []struct {
		name     string
		old, new *corev1.Node
		want     bool
	}{
		{name: "NotReady to Ready passes", old: notReadySpot, new: readySpot, want: true},
		{name: "Ready to NotReady passes", old: readySpot, new: notReadySpot, want: true},
		{name: "Ready to cordoned passes", old: readySpot, new: cordonedSpot, want: true},
		{name: "cordoned to uncordoned passes", old: cordonedSpot, new: readySpot, want: true},
		{name: "Ready to Ready (heartbeat only) is filtered", old: readySpot, new: readySpot.DeepCopy(), want: false},
		{name: "NotReady to cordoned (still not ready) is filtered", old: notReadySpot, new: cordonedSpot, want: false},
		{name: "non-Spot node update is filtered", old: readyOnDemand, new: &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "od-1"}}, want: false},
	}
	for _, tc := range updateCases {
		t.Run(tc.name, func(t *testing.T) {
			if got := p.Update(event.UpdateEvent{ObjectOld: tc.old, ObjectNew: tc.new}); got != tc.want {
				t.Errorf("Update() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestClusterAutoscalerStatusPredicate(t *testing.T) {
	const (
		spotHealthy = `
nodeGroups:
- name: gke-cluster-spot-pool-1234-grp
  health:
    status: Healthy
  scaleUp:
    status: NoActivity
`
		// Same availability as spotHealthy; only the probe timestamp differs.
		spotHealthyNewProbe = `
time: 2026-10-09 11:00:10 +0000 UTC
nodeGroups:
- name: gke-cluster-spot-pool-1234-grp
  health:
    status: Healthy
  scaleUp:
    status: NoActivity
`
		spotBackoff = `
nodeGroups:
- name: gke-cluster-spot-pool-1234-grp
  health:
    status: Healthy
  scaleUp:
    status: Backoff
    backoffInfo:
      errorCode: ZONE_RESOURCE_POOL_EXHAUSTED
`
		noSpotGroups = `
nodeGroups:
- name: gke-cluster-default-pool-1234-grp
  health:
    status: Healthy
`
		unparsable = "nodeGroups: [this is: not valid"
		// A cluster whose name contains "spot": its On-Demand default-pool group recovers from Backoff.
		spotClusterDefaultPoolBackoff = `
nodeGroups:
- name: https://www.googleapis.com/compute/v1/projects/p/zones/z/instanceGroups/gke-spot-cluster-default-pool-1234-grp
  health:
    status: Healthy
  scaleUp:
    status: NoActivity
- name: https://www.googleapis.com/compute/v1/projects/p/zones/z/instanceGroups/gke-spot-cluster-batch-pool-5678-grp
  health:
    status: Healthy
  scaleUp:
    status: Backoff
    backoffInfo:
      errorCode: ZONE_RESOURCE_POOL_EXHAUSTED
`
		spotClusterDefaultPoolHealthy = `
nodeGroups:
- name: https://www.googleapis.com/compute/v1/projects/p/zones/z/instanceGroups/gke-spot-cluster-default-pool-1234-grp
  health:
    status: Healthy
  scaleUp:
    status: NoActivity
- name: https://www.googleapis.com/compute/v1/projects/p/zones/z/instanceGroups/gke-spot-cluster-batch-pool-5678-grp
  health:
    status: Healthy
  scaleUp:
    status: NoActivity
`
		// A Spot node pool whose name does not contain "spot" (only its Nodes identify it as Spot).
		preemptiblePoolBackoff = `
nodeGroups:
- name: gke-cluster-batch-pool-1234-grp
  health:
    status: Healthy
  scaleUp:
    status: Backoff
    backoffInfo:
      errorCode: ZONE_RESOURCE_POOL_EXHAUSTED
`
		preemptiblePoolHealthy = `
nodeGroups:
- name: gke-cluster-batch-pool-1234-grp
  health:
    status: Healthy
  scaleUp:
    status: NoActivity
`
	)

	otherCM := func(status string) *corev1.ConfigMap {
		cm := autoscalerStatusConfigMap(status)
		cm.Namespace = "default"
		return cm
	}

	p := clusterAutoscalerStatusPredicate()

	updateCases := []struct {
		name     string
		old, new *corev1.ConfigMap
		want     bool
	}{
		{name: "unchanged availability (probe timestamp only) is filtered", old: autoscalerStatusConfigMap(spotHealthy), new: autoscalerStatusConfigMap(spotHealthyNewProbe), want: false},
		{name: "Healthy to Backoff passes", old: autoscalerStatusConfigMap(spotHealthy), new: autoscalerStatusConfigMap(spotBackoff), want: true},
		{name: "Backoff to Healthy passes", old: autoscalerStatusConfigMap(spotBackoff), new: autoscalerStatusConfigMap(spotHealthy), want: true},
		{name: "Spot node groups disappearing (switch to node fallback) passes", old: autoscalerStatusConfigMap(spotBackoff), new: autoscalerStatusConfigMap(noSpotGroups), want: true},
		{name: "status becoming unparsable passes", old: autoscalerStatusConfigMap(noSpotGroups), new: autoscalerStatusConfigMap(unparsable), want: true},
		{name: "empty to node groups being reported passes", old: autoscalerStatusConfigMap(""), new: autoscalerStatusConfigMap(noSpotGroups), want: true},
		{name: "unchanged node groups (no Spot node groups) is filtered", old: autoscalerStatusConfigMap(noSpotGroups), new: autoscalerStatusConfigMap(noSpotGroups), want: false},
		{
			name: "Backoff to Healthy passes when the cluster name contains spot",
			old:  autoscalerStatusConfigMap(spotClusterDefaultPoolBackoff),
			new:  autoscalerStatusConfigMap(spotClusterDefaultPoolHealthy),
			want: true,
		},
		{
			name: "Backoff to Healthy passes when the Spot node pool name does not contain spot",
			old:  autoscalerStatusConfigMap(preemptiblePoolBackoff),
			new:  autoscalerStatusConfigMap(preemptiblePoolHealthy),
			want: true,
		},
		{name: "unrelated ConfigMap is filtered", old: otherCM(spotHealthy), new: otherCM(spotBackoff), want: false},
	}
	for _, tc := range updateCases {
		t.Run(tc.name, func(t *testing.T) {
			if got := p.Update(event.UpdateEvent{ObjectOld: tc.old, ObjectNew: tc.new}); got != tc.want {
				t.Errorf("Update() = %v, want %v", got, tc.want)
			}
		})
	}

	t.Run("create and delete pass only for the cluster autoscaler status ConfigMap", func(t *testing.T) {
		caCM := autoscalerStatusConfigMap(spotHealthy)
		if !p.Create(event.CreateEvent{Object: caCM}) || !p.Delete(event.DeleteEvent{Object: caCM}) {
			t.Errorf("expected create/delete of %s to pass", ClusterAutoscalerStatusName)
		}
		if p.Create(event.CreateEvent{Object: otherCM(spotHealthy)}) || p.Delete(event.DeleteEvent{Object: otherCM(spotHealthy)}) {
			t.Errorf("expected create/delete of an unrelated ConfigMap to be filtered")
		}
	})
}
