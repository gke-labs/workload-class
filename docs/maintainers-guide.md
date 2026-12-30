# Maintaining the GKE Spot placement plugin

See the [installation and migration guide](../README.md) for the compatible
upstream revision, sample workload and cleanup instructions.

## Integration boundary

[Upstream WorkloadClass](https://github.com/kubernetes-sigs/workload-class)
owns the shared CRDs, disruption validation and maintenance readiness. Import
`sigs.k8s.io/workload-class/api/v1alpha1` rather than copying or generating
those types here. [api/v1](../api/v1) defines only the GKE policy and its
plugin-specific parameters. The plugin installer must not create, modify or
remove the upstream CRDs or controller.

The [manager](../cmd/main.go) runs two [controllers](../internal/controller)
and two [admission webhooks](../internal/webhook/v1):

1. **Guardrail admission** validates GKE parameters in the
   `spec.constraints.placement` entry named `gke-spot-placement` on an upstream
   `WorkloadClassGuardrail`. Other plugins own their own parameters. For this
   upstream revision, the guardrail also requires
   `spec.constraints.disruption.maxNonDisruptionDurationDays` of at least 1.
2. **Policy reconciliation** resolves a class's explicit
   `workloads.gke.io` / `GKESpotPlacementPolicy` reference and evaluates the
   policy and strategy against the GKE constraints. It reports
   `PlacementPluginAttached` and `PlacementValidated` on the class. The pinned
   upstream controller does not yet set these conditions. Check ownership again
   when updating the dependency.
3. **Pod admission** selects the governing upstream class, including any
   `workloads.x-k8s.io/enforced-class` namespace label. Only mutate new Pods for
   an opted-in class with current placement conditions. Add GKE scheduling
   constraints, not a binding to a particular node. This webhook fails open;
   it is not an enforcement boundary for the cost of a workload.
4. **Runtime reconciliation** distinguishes Spot-targeted Pods in fallback
   from Pods deliberately placed On-Demand. It reports `InFallback` and uses
   Spot nodes and the `kube-system/cluster-autoscaler-status` ConfigMap as
   capacity signals. These are not a reservation of capacity. Reversion
   eviction requests require the upstream `Validated` and `MaintenanceAllowed`
   conditions for the current class generation and use the Kubernetes Eviction
   API, so a PodDisruptionBudget can block them.

Update only plugin-owned conditions. Preserve other status fields across
concurrent updates and check `observedGeneration` before acting on a condition.
Test unrelated profiles, invalid or missing policies and changes in guardrails,
not just the successful placement path.

## Development checks

Run from the plugin checkout. After changing API types or Kubebuilder markers,
regenerate the outputs; do not edit generated CRDs, RBAC, webhook manifests or
deep-copy methods directly.

```sh
make manifests generate
make test
make lint
make build-installer
```

Review `dist/install.yaml` for a single policy CRD, the `gke-spot-system`
namespace and plugin-specific RBAC and webhook resources. Use the [sample](../config/samples)
with the [README](../README.md) to check admission on GKE. Run `make test-e2e`
only in a dedicated Kind test environment, never against a shared cluster.
Kind can test admission and status updates, not real GKE Spot availability.
