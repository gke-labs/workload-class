# GKE Spot placement plugin for WorkloadClass

Use `gke-spot-placement` to target [GKE Spot VMs](https://cloud.google.com/kubernetes-engine/docs/concepts/spot-vms)
for a share of a workload's Pods. The plugin adds scheduling constraints to new
Pods, tracks fallback to On-Demand nodes and can request evictions to move
workloads back to Spot. It does not provision nodes or guarantee Spot capacity.

## Why this repository changed

This repository originally contained both the WorkloadClass controller and the
GKE implementation. The shared APIs and controller now live in
[**kubernetes-sigs/workload-class**](https://github.com/kubernetes-sigs/workload-class).
We removed the second copy so providers can use the same API without maintaining
separate versions of the core controller.

| Install | What it provides |
| --- | --- |
| Upstream WorkloadClass | `WorkloadClass` (namespaced), `WorkloadClassGuardrail` (cluster-scoped) and the controllers for `workloads.x-k8s.io/v1alpha1`. |
| This plugin | `GKESpotPlacementPolicy` (cluster-scoped, `workloads.gke.io/v1`), GKE placement controllers and admission webhooks. |

**Draft dependency:** The plugin imports `sigs.k8s.io/workload-class/api/v1alpha1`.
The placement fields are still proposed in [upstream PR #42](https://github.com/kubernetes-sigs/workload-class/pull/42),
not available on upstream `main` at the time of this draft. [go.mod](go.mod)
temporarily resolves that revision through `github.com/orizabal/workload-class`
(the same commit, checksummed in [go.sum](go.sum)). **Before merging**, switch to
the merged upstream revision and remove the replacement. Use the matching
controller and CRDs below for testing, not an older install or a `latest` image.

### Migrating from the former GKE controller

This is **not an in-place upgrade**. Use a fresh test cluster for the steps below.
The old controller and upstream use overlapping installation names, and running
both sets of webhooks can affect the same Pods. Back up existing resources and
plan the cutover before retiring the old installation. Deleting a CRD deletes
all its instances, including any GKE policies you intend to reuse.

- Recreate classes and guardrails under `workloads.x-k8s.io/v1alpha1`. There is
  no automatic conversion or guarantee of parity with legacy disruption or PDB
  behavior. Review the upstream schema and change namespace labels from
  `workloads.gke.io/enforced-class` to `workloads.x-k8s.io/enforced-class`.
- Move `spec.pluginConstraints.placement` to `spec.constraints.placement` on
  guardrails. GKE parameters belong to the entry named `gke-spot-placement`.
- Keep GKE policies under `workloads.gke.io/v1`. Set both `spec.capacityStrategy`
  and `spec.infrastructureProfileRef` on the class, with **`group: workloads.gke.io`**,
  `kind: GKESpotPlacementPolicy` and the policy name. An omitted group or a
  capacity strategy alone does not opt in.

## Install from source

Start in a checkout of this plugin revision. Run the steps in order in the same
shell; stop if a command fails. You need:

- A GKE test cluster with Kubernetes 1.30+ for webhook match conditions, Spot
  capacity and, for fallback, eligible On-Demand nodes. Use interruptible workloads.
- `kubectl` configured for the cluster, permission to install CRDs, RBAC and
  admission webhooks, and [cert-manager](https://cert-manager.io/docs/installation/)
  running with its CA injector for webhook TLS.
- Git, Bash, Make, Go 1.25.3 or later, Docker and a registry you can push to
  and the cluster can pull from. Build for the architecture of your nodes.

Check your context and replace the example registry path with your own:

```sh
kubectl config current-context
REGISTRY=registry.example.com/my-project
```

### 1. Install upstream first

Skip this step if the matching upstream controller and CRDs are already running.
The pinned PR also includes an experimental `GKESpotPlacementPolicy` in the
**upstream** group. Exclude it in a separate checkout; this plugin uses only
its own `workloads.gke.io` policy.

```sh
CORE_DIR=$(mktemp -d)
CORE_REV=df3358bf2841a196426e43a68beb778a576b8faf
CORE_IMG="$REGISTRY/workload-class:df3358bf"
(
  set -e
  cd "$CORE_DIR"
  git init -q
  git fetch --depth=1 https://github.com/kubernetes-sigs/workload-class.git "$CORE_REV"
  git checkout --detach FETCH_HEAD
  make kustomize
  (cd config/crd && ../../bin/kustomize edit remove resource bases/workloads.x-k8s.io_gkespotplacementpolicies.yaml)
  make docker-build IMG="$CORE_IMG"
  make docker-push IMG="$CORE_IMG"
  make deploy IMG="$CORE_IMG"
)
```

Verify the controller and the placement fields before continuing:

```sh
kubectl rollout status -n workload-class-system deployment/workload-class-controller-manager --timeout=3m
kubectl explain workloadclass.spec.capacityStrategy --api-version=workloads.x-k8s.io/v1alpha1
kubectl explain workloadclass.spec.infrastructureProfileRef --api-version=workloads.x-k8s.io/v1alpha1
kubectl explain workloadclassguardrail.spec.constraints.placement --api-version=workloads.x-k8s.io/v1alpha1
```

### 2. Install the plugin

From the plugin checkout, build a separate image and render the installer for
that image. Keep the generated bundle for removal. Before creating Pods, wait
for cert-manager to inject the webhook CA bundle as well as for the rollout.

```sh
IMG="$REGISTRY/gke-spot:$(git rev-parse --short HEAD)"
make docker-build IMG="$IMG"
make docker-push IMG="$IMG"
make build-installer IMG="$IMG"
kubectl apply -f dist/install.yaml
kubectl wait --for=condition=Established crd/gkespotplacementpolicies.workloads.gke.io --timeout=1m
kubectl rollout status -n gke-spot-system deployment/gke-spot-controller-manager --timeout=3m
kubectl wait --for='jsonpath={.webhooks[0].clientConfig.caBundle}' --timeout=2m \
  mutatingwebhookconfiguration/gke-spot-mutating-webhook-configuration
```

## Try Spot placement

Use an application namespace. The plugin skips Pod mutation and reversion
evictions in `kube-system`, `cert-manager`, `workload-class-system` and
`gke-spot-system`, even if a class there references a GKE policy.

The [sample policy](config/samples/gkespotplacementpolicy_sample.yaml) and
[sample class](config/samples/workloadclass_spot_sample.yaml) target 80% Spot
for Pods labeled `app=spot-batch` in `spot-sample`. The ratio is a target, not
a quota. `FallbackToOnDemand` permits On-Demand charges; `Fail` instead requires
Spot for Spot-targeted Pods, which can leave them Pending. The sample uses
`reversion.action: None` to stay on On-Demand after fallback. Choose `Lazy` to
retry Spot on natural Pod replacement or `Active` to request evictions when
Spot capacity returns.

> **Eviction safety:** Before using `Active` or a guardrail's `maxFallbackDuration`,
> configure your own PodDisruptionBudgets. The pinned upstream controller reports
> maintenance status but does not create PDBs or intercept evictions. Status can
> become stale across maintenance windows if that controller is unavailable.

Apply the policy and class **before** creating Pods. Wait for attachment and
validation; the webhook does not retrofit existing Pods.

```sh
kubectl apply -f config/samples/gkespotplacementpolicy_sample.yaml
kubectl apply -f config/samples/workloadclass_spot_sample.yaml
WC=workloadclasses.workloads.x-k8s.io/spot-batch-workload
kubectl wait -n spot-sample --for=condition=PlacementPluginAttached "$WC" --timeout=1m
kubectl wait -n spot-sample --for=condition=PlacementValidated "$WC" --timeout=1m
kubectl create deployment spot-batch -n spot-sample --image=registry.k8s.io/pause:3.9 --replicas=5
kubectl get pods -n spot-sample -l app=spot-batch -o wide
kubectl get nodes -L cloud.google.com/gke-spot
kubectl describe -n spot-sample "$WC"
```

Compare each Pod's node with the `cloud.google.com/gke-spot=true` label. Check
`InFallback` on the class for Spot-targeted Pods running on fallback capacity.
If a wait times out, inspect the condition messages with `kubectl describe`
before creating the Deployment. A webhook outage can admit unmodified Pods;
check `kubectl logs -n gke-spot-system deployment/gke-spot-controller-manager`
and the webhook certificates if scheduling constraints are missing.

## Remove the sample and plugin

Only run this cleanup on the test installation. Removing the sample deletes the entire
`spot-sample` namespace. The plugin bundle deletes `gke-spot-system` and the
**policy CRD and all GKE policies**. Back up policies and detach any other
classes first. This leaves the upstream controller, its CRDs and cert-manager
installed.

```sh
kubectl delete -f config/samples/workloadclass_spot_sample.yaml
kubectl delete -f config/samples/gkespotplacementpolicy_sample.yaml
kubectl delete -f dist/install.yaml
```

## Contributing and license

See [how to contribute](docs/contributing.md), the [maintainers guide](docs/maintainers-guide.md)
and the [Apache 2.0 license](LICENSE).

This is not an officially supported Google product.
This project is not eligible for the Google Open Source Software Vulnerability Rewards Program.
