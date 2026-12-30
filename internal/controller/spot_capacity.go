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
	"fmt"
	"maps"
	"regexp"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/yaml"

	"github.com/gke-labs/workload-class/internal/utils"
	workloadsv1alpha1 "sigs.k8s.io/workload-class/api/v1alpha1"
)

const (
	// ClusterAutoscalerStatusNamespace is the namespace of the GKE cluster autoscaler status ConfigMap.
	ClusterAutoscalerStatusNamespace = "kube-system"
	// ClusterAutoscalerStatusName is the name of the GKE cluster autoscaler status ConfigMap.
	ClusterAutoscalerStatusName = "cluster-autoscaler-status"

	// gkeNodePoolLabelKey is the GKE node label holding the node's node pool name.
	gkeNodePoolLabelKey = "cloud.google.com/gke-nodepool"
	// toBeDeletedByClusterAutoscalerTaint is the taint the cluster autoscaler puts on nodes it is scaling down.
	toBeDeletedByClusterAutoscalerTaint = "ToBeDeletedByClusterAutoscaler"
)

// clusterAutoscalerStatus is the subset of the cluster autoscaler's YAML status (the "status" key of
// the cluster-autoscaler-status ConfigMap) needed to determine Spot node group availability.
type clusterAutoscalerStatus struct {
	NodeGroups []clusterAutoscalerNodeGroup `json:"nodeGroups"`
}

type clusterAutoscalerNodeGroup struct {
	Name    string                            `json:"name"`
	Health  clusterAutoscalerNodeGroupHealth  `json:"health"`
	ScaleUp clusterAutoscalerNodeGroupScaleUp `json:"scaleUp"`
}

type clusterAutoscalerNodeGroupHealth struct {
	Status string `json:"status"`
}

type clusterAutoscalerNodeGroupScaleUp struct {
	Status      string                        `json:"status"`
	BackoffInfo *clusterAutoscalerBackoffInfo `json:"backoffInfo,omitempty"`
}

type clusterAutoscalerBackoffInfo struct {
	ErrorCode    string `json:"errorCode,omitempty"`
	ErrorMessage string `json:"errorMessage,omitempty"`
}

// checkSpotCapacity reports whether Spot capacity can currently be provisioned in the cluster.
//
// It inspects the kube-system/cluster-autoscaler-status ConfigMap for Spot node groups: Spot capacity is
// available if any Spot node group is Healthy and not in scale-up Backoff (e.g. a stockout reported as
// ZONE_RESOURCE_POOL_EXHAUSTED). If the ConfigMap is missing, unparsable, or reports no Spot node groups,
// it falls back to checking for Ready, schedulable Spot nodes.
func (r *GKESpotPlacementReconciler) checkSpotCapacity(ctx context.Context) (bool, error) {
	log := logf.FromContext(ctx)

	cm := &corev1.ConfigMap{}
	err := r.Get(ctx, types.NamespacedName{Namespace: ClusterAutoscalerStatusNamespace, Name: ClusterAutoscalerStatusName}, cm)
	if err != nil && !apierrors.IsNotFound(err) {
		return false, fmt.Errorf("failed to get %s/%s ConfigMap: %w", ClusterAutoscalerStatusNamespace, ClusterAutoscalerStatusName, err)
	}

	if err == nil {
		pools, poolsErr := r.nodePools(ctx)
		if poolsErr != nil {
			return false, poolsErr
		}
		available, found, parseErr := spotCapacityFromAutoscalerStatus(cm.Data["status"], pools)
		if parseErr != nil {
			log.Error(parseErr, "Failed to parse cluster autoscaler status; falling back to Spot node readiness")
		} else if found {
			return available, nil
		}
	}

	return r.hasReadySpotNodes(ctx)
}

// spotCapacityFromAutoscalerStatus parses the cluster autoscaler status and reports whether any Spot node
// group is available. found is false when the status is empty or contains no Spot node groups. Node groups are
// classified with isSpotNodeGroup, using the node pools known from the cluster's Nodes (pools may be nil).
func spotCapacityFromAutoscalerStatus(rawStatus string, pools nodePoolIndex) (available, found bool, err error) {
	status, err := parseAutoscalerStatus(rawStatus)
	if err != nil {
		return false, false, err
	}

	// Every node group of the cluster shares the "gke-<cluster>" prefix; learn it from any group of a known pool.
	clusterPrefix := ""
	for _, ng := range status.NodeGroups {
		if _, prefix, ok := pools.match(nodeGroupBaseName(ng.Name)); ok {
			clusterPrefix = prefix
			break
		}
	}

	for _, ng := range status.NodeGroups {
		if !isSpotNodeGroup(ng.Name, pools, clusterPrefix) {
			continue
		}
		found = true
		if isSpotNodeGroupAvailable(ng) {
			return true, true, nil
		}
	}
	return false, found, nil
}

// parseAutoscalerStatus parses the cluster autoscaler YAML status. An empty status parses to no node groups.
func parseAutoscalerStatus(rawStatus string) (clusterAutoscalerStatus, error) {
	var status clusterAutoscalerStatus
	if strings.TrimSpace(rawStatus) == "" {
		return status, nil
	}
	err := yaml.Unmarshal([]byte(rawStatus), &status)
	return status, err
}

// nodeGroupAvailability parses the cluster autoscaler status and returns, for every node group (Spot or not), whether
// it is available (see isSpotNodeGroupAvailable).
func nodeGroupAvailability(rawStatus string) (map[string]bool, error) {
	status, err := parseAutoscalerStatus(rawStatus)
	if err != nil {
		return nil, err
	}
	availability := make(map[string]bool, len(status.NodeGroups))
	for _, ng := range status.NodeGroups {
		availability[ng.Name] = isSpotNodeGroupAvailable(ng)
	}
	return availability, nil
}

// instanceGroupSuffix matches the end of a GKE instance group name after the node pool name: "-<hash>-grp".
var instanceGroupSuffix = regexp.MustCompile(`^-[0-9a-f]+-grp$`)

// nodeGroupBaseName returns the instance group name from a cluster autoscaler node group name. On GKE, the node
// group name is the full instance group URL
// (https://www.googleapis.com/compute/v1/projects/<project>/zones/<zone>/instanceGroups/gke-<cluster>-<pool>-<hash>-grp),
// so only the last path segment is kept, so that the project ID cannot affect the classification.
func nodeGroupBaseName(name string) string {
	return strings.ToLower(name[strings.LastIndex(name, "/")+1:])
}

// isSpotNodeGroup reports whether a cluster autoscaler node group is a Spot node group, since the autoscaler
// status does not expose node labels:
//   - If the instance group belongs to a node pool known from the cluster's Nodes, that pool's Nodes decide.
//   - Otherwise (e.g. a Spot pool scaled to zero), the group is Spot if "spot" appears in its instance group name
//     after the "gke-<cluster>" prefix (when it is known), so that a cluster name containing "spot" does not
//     make every pool look like a Spot pool.
func isSpotNodeGroup(name string, pools nodePoolIndex, clusterPrefix string) bool {
	base := nodeGroupBaseName(name)
	if pool, _, ok := pools.match(base); ok {
		return pools[pool]
	}
	if clusterPrefix != "" {
		base = strings.TrimPrefix(base, clusterPrefix)
	}
	return strings.Contains(base, "spot")
}

// nodePoolIndex maps the GKE node pool names of the cluster's Nodes (cloud.google.com/gke-nodepool) to whether the
// pool is a Spot pool.
type nodePoolIndex map[string]bool

// match returns the longest known node pool whose instance group name is base ("gke-<cluster>-<pool>-<hash>-grp"),
// along with the "gke-<cluster>" prefix before it. The longest match wins so that a pool named "pool" does not
// claim the instance groups of a pool named "spot-pool".
func (idx nodePoolIndex) match(base string) (pool, prefix string, ok bool) {
	for p := range idx {
		i := strings.LastIndex(base, "-"+p+"-")
		if i < 0 || !instanceGroupSuffix.MatchString(base[i+1+len(p):]) {
			continue
		}
		if !ok || len(p) > len(pool) {
			pool, prefix, ok = p, base[:i], true
		}
	}
	return pool, prefix, ok
}

// nodePools returns the node pools of the cluster's Nodes and whether each one is a Spot pool.
func (r *GKESpotPlacementReconciler) nodePools(ctx context.Context) (nodePoolIndex, error) {
	nodes := &corev1.NodeList{}
	if err := r.List(ctx, nodes); err != nil {
		return nil, fmt.Errorf("failed to list Nodes: %w", err)
	}
	pools := nodePoolIndex{}
	for i := range nodes.Items {
		if pool := nodes.Items[i].Labels[gkeNodePoolLabelKey]; pool != "" {
			pools[strings.ToLower(pool)] = pools[strings.ToLower(pool)] || utils.IsSpotNode(&nodes.Items[i])
		}
	}
	return pools, nil
}

// isSpotNodeGroupAvailable reports whether the node group is Healthy and able to scale up (not in Backoff
// and not reporting a backoff error).
func isSpotNodeGroupAvailable(ng clusterAutoscalerNodeGroup) bool {
	if !strings.EqualFold(ng.Health.Status, "Healthy") {
		return false
	}
	if strings.EqualFold(ng.ScaleUp.Status, "Backoff") {
		return false
	}
	return ng.ScaleUp.BackoffInfo == nil || ng.ScaleUp.BackoffInfo.ErrorCode == ""
}

// hasReadySpotNodes reports whether the cluster has at least one schedulable Spot node with Ready=True.
func (r *GKESpotPlacementReconciler) hasReadySpotNodes(ctx context.Context) (bool, error) {
	nodes := &corev1.NodeList{}
	if err := r.List(ctx, nodes, client.MatchingLabels{utils.SpotLabelKey: utils.SpotLabelValue}); err != nil {
		return false, fmt.Errorf("failed to list Spot nodes: %w", err)
	}

	for i := range nodes.Items {
		if isReadySpotNode(&nodes.Items[i]) {
			return true, nil
		}
	}
	return false, nil
}

// isSpotNodeObj reports whether obj is a Node carrying the GKE Spot label.
func isSpotNodeObj(obj client.Object) bool {
	node, ok := obj.(*corev1.Node)
	return ok && utils.IsSpotNode(node)
}

// isReadySpotNode reports whether node is a schedulable GKE Spot node with Ready=True that is not being deleted
// (by the API server or by the cluster autoscaler scaling it down).
func isReadySpotNode(node *corev1.Node) bool {
	if !utils.IsSpotNode(node) || node.Spec.Unschedulable || !node.DeletionTimestamp.IsZero() {
		return false
	}
	for _, taint := range node.Spec.Taints {
		if taint.Key == toBeDeletedByClusterAutoscalerTaint {
			return false
		}
	}
	for _, cond := range node.Status.Conditions {
		if cond.Type == corev1.NodeReady && cond.Status == corev1.ConditionTrue {
			return true
		}
	}
	return false
}

// isClusterAutoscalerStatus reports whether obj is the kube-system/cluster-autoscaler-status ConfigMap.
func isClusterAutoscalerStatus(obj client.Object) bool {
	return obj != nil &&
		obj.GetNamespace() == ClusterAutoscalerStatusNamespace &&
		obj.GetName() == ClusterAutoscalerStatusName
}

// clusterAutoscalerStatusPredicate filters ConfigMap events down to the cluster autoscaler status ConfigMap.
// The cluster autoscaler rewrites the ConfigMap every few seconds (e.g. with fresh probe timestamps), so
// updates are only passed through when the availability of a node group changes.
func clusterAutoscalerStatusPredicate() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc:  func(e event.CreateEvent) bool { return isClusterAutoscalerStatus(e.Object) },
		DeleteFunc:  func(e event.DeleteEvent) bool { return isClusterAutoscalerStatus(e.Object) },
		GenericFunc: func(e event.GenericEvent) bool { return isClusterAutoscalerStatus(e.Object) },
		UpdateFunc: func(e event.UpdateEvent) bool {
			if !isClusterAutoscalerStatus(e.ObjectNew) {
				return false
			}
			return spotAvailabilityChanged(e.ObjectOld, e.ObjectNew)
		},
	}
}

// spotAvailabilityChanged reports whether the availability of any node group in the cluster autoscaler status
// differs between the old and new ConfigMap, including node groups being added or removed and the status
// becoming (un)parsable.
//
// Node groups are deliberately not classified as Spot here: checkSpotCapacity classifies them using the node pools
// of the cluster's Nodes, which a predicate cannot see. Comparing every node group's availability still filters out
// the routine timestamp-only rewrites, without dropping a Spot recovery (Backoff to Healthy) because a node group
// was misclassified (e.g. a cluster name containing "spot", or a Spot node pool whose name does not).
func spotAvailabilityChanged(oldObj, newObj client.Object) bool {
	oldCM, okOld := oldObj.(*corev1.ConfigMap)
	newCM, okNew := newObj.(*corev1.ConfigMap)
	if !okOld || !okNew {
		return true
	}

	oldAvailability, oldErr := nodeGroupAvailability(oldCM.Data["status"])
	newAvailability, newErr := nodeGroupAvailability(newCM.Data["status"])
	return (oldErr == nil) != (newErr == nil) || !maps.Equal(oldAvailability, newAvailability)
}

// spotNodeReadinessPredicate filters Node events down to GKE Spot nodes whose schedulable+Ready state changes
// (for the Ready-node fallback when cluster-autoscaler-status is absent or lists no Spot node groups).
func spotNodeReadinessPredicate() predicate.Predicate {
	ready := func(obj client.Object) bool {
		node, ok := obj.(*corev1.Node)
		return ok && isReadySpotNode(node)
	}
	return predicate.Funcs{
		CreateFunc:  func(e event.CreateEvent) bool { return ready(e.Object) },
		DeleteFunc:  func(e event.DeleteEvent) bool { return ready(e.Object) },
		GenericFunc: func(e event.GenericEvent) bool { return false },
		UpdateFunc:  func(e event.UpdateEvent) bool { return ready(e.ObjectOld) != ready(e.ObjectNew) },
	}
}

// findWorkloadClassesForClusterAutoscalerStatus enqueues all GKE-managed WorkloadClasses that track Spot
// fallback when the cluster autoscaler status ConfigMap changes.
func (r *GKESpotPlacementReconciler) findWorkloadClassesForClusterAutoscalerStatus(ctx context.Context, obj client.Object) []reconcile.Request {
	if !isClusterAutoscalerStatus(obj) {
		return nil
	}
	return r.enqueueSpotTargetingWorkloadClasses(ctx)
}

// findWorkloadClassesForSpotNode enqueues all GKE-managed WorkloadClasses that track Spot fallback when a
// GKE Spot node changes readiness.
func (r *GKESpotPlacementReconciler) findWorkloadClassesForSpotNode(ctx context.Context, obj client.Object) []reconcile.Request {
	if !isSpotNodeObj(obj) {
		return nil
	}
	return r.enqueueSpotTargetingWorkloadClasses(ctx)
}

func (r *GKESpotPlacementReconciler) enqueueSpotTargetingWorkloadClasses(ctx context.Context) []reconcile.Request {
	workloadClasses := &workloadsv1alpha1.WorkloadClassList{}
	if err := r.List(ctx, workloadClasses); err != nil {
		logf.FromContext(ctx).Error(err, "Failed to list WorkloadClasses for Spot capacity change")
		return nil
	}

	var requests []reconcile.Request
	for i := range workloadClasses.Items {
		wc := &workloadClasses.Items[i]
		if !utils.IsGKESpotManaged(wc) || !tracksFallback(wc) {
			continue
		}
		requests = append(requests, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(wc)})
	}
	return requests
}
