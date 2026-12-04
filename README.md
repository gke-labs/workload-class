# GKE Workload Class Controller

WorkloadClass establishes a high-level control layer, allowing Platform Engineers to define operational guardrails and Workload Owners to simply declare their desired workload outcomes.

This project implements the GKE Workload Class feature. It allows platform engineers and workload owners to collaborate on managing workload disruptions during maintenance, on placing workloads on Spot VMs (see [Spot Placement](#spot-placement)), and on autoscaling and rightsizing workloads (see [Resource Management](#resource-management)).

## Disclaimer

This is not an officially supported Google product.
This project is not eligible for the Google Open Source Software Vulnerability Rewards Program.

## Description
The Workload Class Controller manages the lifecycle of disruption policies, ensuring they adhere to organizational guardrails.

A Validating Admission Webhook intercepts eviction requests for pods and enforces temporal constraints (allowed windows) and pod lifecycle protection (minimum run duration). The webhook resolves the applicable `WorkloadClass` for a pod using the following order of precedence:
1. **Namespace-enforced class**: If the pod's namespace has the `workloads.gke.io/enforced-class` label, the named `WorkloadClass` is enforced for every pod in the namespace, overriding `podSelector` matching. It is not a fallback default.
2. **Pod label selectors**: If the namespace doesn't enforce a class, the webhook selects the `WorkloadClass` in the pod's namespace that has the highest specificity (matching label selectors) against the pod. If multiple `WorkloadClasses` have the same specificity, the oldest `WorkloadClass` takes precedence. Overlapping `podSelector`s are also reported on the `WorkloadClass` status (see [Testing Selector Overlap Validation](#example-usage)).

### Disruption Policy Semantics

- **Unset fields:** Omitting `allowedDisruptionWindows` allows disruption at any time on every day. A window with an empty `daysOfWeek` applies to every day of the week. A `maxNonDisruptionDurationDays` of `0` (or unset) means no upper bound.
- **Windows and time zones:** `startTime` and `endTime` are interpreted in the window's `timeZone` (UTC if omitted), and `daysOfWeek` is evaluated in that time zone. A window that crosses midnight belongs to the day it starts: `daysOfWeek: [Monday]` with `22:00`-`04:00` covers Monday 22:00 to Tuesday 04:00. `timeZone` must be an IANA name such as `UTC`, `EST`, or `America/Argentina/Buenos_Aires`; `Local` is rejected because it depends on where the controller runs.
- **`graceTerminationDurationSeconds`:** While a governed pod is terminating and less than this many seconds have passed since its `deletionTimestamp`, `maintenanceReadiness` stays `NotReady` so in-flight terminations finish before further disruptions. It doesn't override `terminationGracePeriodSeconds`, and the controller doesn't set the eviction's `gracePeriodSeconds`.
- **Guardrails:** Unset guardrail constraints aren't enforced. With several guardrails, the strictest limit for each field applies (the intersection of `daysOfWeek`, and the minimum `maxAllowedWindows` and `maxNonDisruptionDurationDays`). A `WorkloadClass` that leaves a field unset doesn't comply with a guardrail that limits it, for example `maxNonDisruptionDurationDays: 0` with a guardrail limit of `30`. Creating or updating a guardrail is never blocked by existing `WorkloadClasses`; the webhook returns a warning for each non-compliant `WorkloadClass`, and the controller marks it `Validated=False`.

The controller also expresses each workload's disruption policy as a PodDisruptionBudget for every pod a `WorkloadClass` governs (see [Per-Pod PodDisruptionBudgets](#per-pod-poddisruptionbudgets)).

## Example Usage

**1. Platform Engineer defines a Guardrail**

The platform team creates a `WorkloadClassGuardrail` (Cluster-scoped) to enforce organizational limits:

```yaml
apiVersion: workloads.gke.io/v1
kind: WorkloadClassGuardrail
metadata:
  name: default
spec:
  constraints:
    disruption:
      daysOfWeek:
        - Saturday
        - Sunday
      maxAllowedWindows: 2
      maxNonDisruptionDurationDays: 30
```

**2. Workload Owner defines a WorkloadClass**

The workload owner creates a `WorkloadClass` (Namespace-scoped) to protect their specific pods from disruption during active hours:

```yaml
apiVersion: workloads.gke.io/v1
kind: WorkloadClass
metadata:
  name: critical-batch
  namespace: sample
spec:
  podSelector:
    matchLabels:
      role: batch-processor
  disruptionPolicy:
    allowedDisruptionWindows:
      - name: "weekend-maintenance"
        daysOfWeek:
          - Saturday
          - Sunday
        startTime: "00:00"
        endTime: "04:00"
        timeZone: "America/Toronto"
    minInitialRunDurationDays: 2
    maxNonDisruptionDurationDays: 1
    allowedDisruptionsOutsideOfWindow:
      - kind: ServiceAccount
        name: vpa-updater
        namespace: kube-system
      # Managed GKE Cluster Autoscaler authenticates as User "system:cluster-autoscaler".
      - kind: User
        name: system:cluster-autoscaler
      # Self-hosted Cluster Autoscaler typically authenticates as a ServiceAccount in kube-system.
      - kind: ServiceAccount
        name: cluster-autoscaler
        namespace: kube-system
```

**3. (Optional) Assign a Default WorkloadClass to a Namespace**

You can assign a default `WorkloadClass` to a namespace using a label. This namespace-level default takes precedence over all individual pod label selectors in that namespace: if a default is defined, it will be applied to all pods in the namespace, ignoring any other matching `WorkloadClass` selectors.

```yaml
apiVersion: v1
kind: Namespace
metadata:
  name: sample
  labels:
    workloads.gke.io/enforced-class: critical-batch
```

**4. Testing the Capabilities**

**A. Testing Disruption Webhooks**

You can deploy a dummy deployment that matches the `WorkloadClass` selector and attempt to disrupt its pods. If the current time is outside the `weekend-maintenance` window, the webhook will intercept and reject the disruption:

```sh
# 1. Apply the CRDs, dummy deployment, and sample namespace
kubectl apply -k config/samples/

# 2. Attempt to evict the deployment's pod outside the maintenance window using the Eviction API
kubectl proxy &
PROXY_PID=$!
sleep 2

POD_NAME=$(kubectl get pods -n sample -l role=batch-processor -o jsonpath='{.items[0].metadata.name}')
curl -s -X POST "http://127.0.0.1:8001/api/v1/namespaces/sample/pods/$POD_NAME/eviction" \
  -H "Content-Type: application/json" \
  -d "{\"apiVersion\": \"policy/v1\", \"kind\": \"Eviction\", \"metadata\": {\"name\": \"$POD_NAME\", \"namespace\": \"sample\"}}"

kill $PROXY_PID
```
*Expected Output (if outside window):*
```json
{
  "kind": "Status",
  "apiVersion": "v1",
  "metadata": {},
  "status": "Failure",
  "message": "admission webhook \"vpoddisruption.gke.io\" denied the request: Eviction blocked: currently outside of allowed disruption windows for WorkloadClass critical-batch",
  "reason": "Forbidden",
  "code": 403
}
```

**B. Testing Guardrail Validation**

You can attempt to update the `WorkloadClass` with an invalid policy that violates the `WorkloadClassGuardrail` (e.g., setting 32 maxNonDisruptionDurationDays when the guardrail only allows 30). The validation will fail and the WorkloadClass Status will be updated. The message reports the effective guardrail limit, but not the names of the cluster-scoped guardrails:

```sh
# Attempt to apply a WorkloadClass with too many windows or invalid duration
kubectl apply -f config/samples/workloads_v1_workloadclass.yaml
```
*Expected Status (if invalid):*
```sh
# Describe the WorkloadClass
kubectl describe workloadclass critical-workload -n demo
```
```
Status:
  Conditions:
    Last Transition Time:  2026-06-05T14:59:29Z
    Message:               `maxNonDisruptionDurationDays` must be between 1 and 30, inclusive (guardrail limit), got 32 (0 means no limit)
    Reason:                ValidationFailed
    Status:                False
    Type:                  Validated
  Maintenance Readiness:   NotReady
Events:                    <none>
```

**C. Testing Selector Overlap Validation**

If the `podSelector`s of two `WorkloadClass` resources in the same namespace could select the same pod (for example `{role: batch-processor}` and `{role: batch-processor, tier: web}`), the controller sets `Validated=False` with reason `SelectorOverlap` on **both** `WorkloadClasses`, so whichever team inspects their `WorkloadClass` sees the conflict:

```sh
# Apply a duplicate WorkloadClass in the same namespace with the same selector
kubectl apply -f config/samples/workloads_v1_workloadclass_duplicate.yaml

# Describe the duplicate WorkloadClass
kubectl describe workloadclass critical-batch-duplicate -n sample
```
```
Status:
  Conditions:
    Message:               `podSelector` must not select the same Pods as another WorkloadClass in the namespace, but it overlaps with the `podSelector` of 'critical-batch'
    Reason:                SelectorOverlap
    Status:                False
    Type:                  Validated
```

Guardrail and spec violations take precedence: if the `WorkloadClass` also violates a guardrail, the reason is `ValidationFailed` and the message includes the overlap. A `WorkloadClass` that is only flagged with `SelectorOverlap` still complies with the guardrails, so it keeps governing the pods it is the best match for: the webhook enforces its policy, and the controller keeps its PDBs. Overlap isn't reported in a namespace that enforces a class with `workloads.gke.io/enforced-class`, because `podSelector`s aren't used there.

**D. Evicting as an Allowed Subject Outside the Window**

The sample `WorkloadClass` allows `kube-system/cluster-autoscaler` to disrupt pods outside of its windows. Evicting as that service account outside the window takes two attempts: the first is rejected by the pod's closed PDB while the controller leases it, and a retry succeeds (see [Leasing for Allowed Subjects](#leasing-for-allowed-subjects)):

```sh
POD_NAME=$(kubectl get pods -n sample -l role=batch-processor -o jsonpath='{.items[0].metadata.name}')
cat > /tmp/eviction.json <<EOF
{"apiVersion": "policy/v1", "kind": "Eviction", "metadata": {"name": "$POD_NAME", "namespace": "sample"}}
EOF

# 1. The first attempt is admitted by the webhook but rejected by the pod's PDB
kubectl create --raw "/api/v1/namespaces/sample/pods/$POD_NAME/eviction" -f /tmp/eviction.json \
  --as=system:serviceaccount:kube-system:cluster-autoscaler
# Error from server (TooManyRequests): Cannot evict pod as it would violate the pod's disruption budget.

# 2. After a few seconds, the controller has leased the pod's PDB to the cluster autoscaler
kubectl get pdb "workload-$POD_NAME" -n sample \
  -o jsonpath='{.spec.maxUnavailable} {.metadata.annotations.workloads\.gke\.io/bypass-owner}'
# 100% system:serviceaccount:kube-system:cluster-autoscaler

# 3. The retry succeeds
kubectl create --raw "/api/v1/namespaces/sample/pods/$POD_NAME/eviction" -f /tmp/eviction.json \
  --as=system:serviceaccount:kube-system:cluster-autoscaler
```

> **NOTE:** Impersonating the service account with `--as` requires impersonation permissions, and the service account needs permission to create `pods/eviction`.

## Per-Pod PodDisruptionBudgets

In addition to the webhook, the controller expresses each workload's disruption policy as standard PodDisruptionBudgets (PDBs), which Kubernetes components such as the cluster autoscaler, `kubectl drain`, and node upgrades already respect when planning and performing disruptions. It creates a PDB for each pod a `WorkloadClass` governs.

### Which Pods Get a PDB

A pod is governed by its best-match `WorkloadClass`, using the same precedence as the webhook: the namespace's enforced class if one is set, otherwise the most specific matching `podSelector` (the oldest wins ties). The controller creates a PDB for every governed pod, except:

- **Pods already covered by a user-created PDB.** If any PDB not managed by a `WorkloadClass` selects a pod, the user's PDB takes precedence and the controller doesn't create one. If a user creates such a PDB later, the controller deletes its PDB for the pod, and recreates it if the user's PDB is removed.
- **Terminating or completed pods.**

> **NOTE:** A `WorkloadClass` without a `podSelector` only governs pods when the namespace enforces it.

### PDB Spec

Each PDB is named `workload-<pod name>`. The controller labels the pod with `workloads.gke.io/pod-uid: <pod UID>`, and the PDB selects only that label, so it covers exactly one pod and never a later pod that reuses the same name. The PDB uses `unhealthyPodEvictionPolicy: IfHealthyBudget` when closed (`maxUnavailable: 0`) and defaults to `AlwaysAllow` when open (`maxUnavailable: 100%`, configurable via `spec.disruptionPolicy.unhealthyPodEvictionPolicy`), and its `maxUnavailable` follows the `WorkloadClass`:

| `WorkloadClass` state | `maxUnavailable` |
| --- | --- |
| `DisruptionValidated=True` and `MaintenanceReadiness: NotReady` (outside a window, or a pod hasn't met `minInitialRunDurationDays`) | `0`: evictions are blocked (even if `Validated=False` due to a placement/plugin failure). |
| `MaintenanceReadiness: Ready` or `Overdue` | `100%`: evictions are allowed. |
| `DisruptionValidated=False` with reason `SelectorOverlap` only | Same as `DisruptionValidated=True`: each pod is governed by its best match, so overlap doesn't open PDBs. |
| `DisruptionValidated=False` (fails disruption guardrail validation) | `100%`: the controller opens existing PDBs instead of deleting them, and doesn't create new ones. |

```sh
kubectl get pdb -n sample
```
```
NAME                                        MIN AVAILABLE   MAX UNAVAILABLE   ALLOWED DISRUPTIONS   AGE
workload-test-deployment-5f8c7d9b6c-x2k4p   N/A             0                 0                     2m
```

> **NOTE:** The controller only creates PDBs for a `WorkloadClass` that passed validation against at least one `WorkloadClassGuardrail`. The system namespaces `kube-system`, `cert-manager`, and `workload-class-system` (or the Helm `.Release.Namespace`) are excluded from the `vpoddisruption.gke.io` validating webhook to prevent node-drain deadlocks; `WorkloadClass` objects placed in those namespaces are marked `Validated=False` and do not receive closed Per-Pod PDBs. When a `WorkloadClass` is not protecting pods (its PDBs are opened due to guardrail violations, an invalid spec, no guardrails, or selector overlap without guardrails) or an authorized-subject lease is active, managed Per-Pod PDBs always force `unhealthyPodEvictionPolicy: AlwaysAllow` regardless of `spec.disruptionPolicy.unhealthyPodEvictionPolicy`.
>
> **Upgrade note:** Before [`#126`](https://github.com/gke-labs/workload-class/pull/126), every managed Per-Pod PDB used `IfHealthyBudget`. On the first reconcile after upgrading to a version that includes [`#126`](https://github.com/gke-labs/workload-class/pull/126), existing open Per-Pod PDBs (`maxUnavailable: 100%`)—including open-window (`Ready`/`Overdue`) PDBs, PDBs opened because the `WorkloadClass` is not protecting pods, and authorized-subject leased PDBs—switch from `IfHealthyBudget` to `AlwaysAllow`, so unhealthy (`Running` but not `Ready`) pods become evictable (previously, a single-pod PDB with no healthy pods rejected their eviction). Setting `spec.disruptionPolicy.unhealthyPodEvictionPolicy: IfHealthyBudget` restores the prior behavior for open disruption windows (`Ready`/`Overdue`), but does **not** apply to PDBs opened for non-protecting `WorkloadClass`es or active leases, where `AlwaysAllow` is always forced.

### Emergency Override & Last-Resort Recovery

Setting `spec.constraints.disruption.emergencyOverride: true` on any `WorkloadClassGuardrail` places every `WorkloadClass` in the cluster into `MaintenanceReadiness: Ready`, opens managed Per-Pod PDBs to `maxUnavailable: 100%`, and instructs the disruption webhook to admit evictions immediately.

> **WARNING:** Because both `vpoddisruption.gke.io` and `vworkloadclassguardrail-v1.kb.io` run with `failurePolicy: Fail`, toggling `emergencyOverride: true` requires a healthy controller-manager. If the manager is down and blocking drains or `WorkloadClassGuardrail` updates, remove the validating webhook configuration and managed Per-Pod PDBs directly:
> ```sh
> # Kustomize / dist/install.yaml name (for Helm installs, use <release-fullname>-validating-webhook-configuration,
> # or find the exact name with: kubectl get validatingwebhookconfiguration)
> kubectl delete validatingwebhookconfiguration workload-class-validating-webhook-configuration
> kubectl delete pdb -A -l workloads.gke.io/pod-uid
> ```

### Ownership and Cleanup

Each PDB is owned by its pod's `WorkloadClass` through a controller owner reference, so deleting the `WorkloadClass` deletes its PDBs. The controller also deletes a pod's PDB when the pod is deleted, starts terminating, or reaches a terminal phase, when a user-created PDB starts covering it, or when no `WorkloadClass` governs it anymore.

When a pod's best-match `WorkloadClass` changes, for example because the namespace starts enforcing a class or a more specific `WorkloadClass` is created, the new `WorkloadClass` takes ownership of the existing PDB rather than deleting and recreating it. The controller never modifies a user-created PDB, even one that happens to be named `workload-<pod name>`.

### Leasing for Allowed Subjects

Subjects listed in `allowedDisruptionsOutsideOfWindow` (such as the cluster autoscaler or VPA) are admitted by the webhook regardless of disruption windows and `minInitialRunDurationDays`. When their eviction targets a pod whose PDB is closed, the pod's PDB is temporarily opened for them with a **lease**:

```mermaid
sequenceDiagram
  participant S as Allowed subject
  participant API as API server
  participant W as Disruption webhook
  participant C as WorkloadClass controller
  S->>API: Evict pod
  API->>W: Admission review
  W-->>C: Request a lease on the pod's PDB
  W->>API: Allowed
  API-->>S: 429: the PDB does not allow the disruption
  C->>API: Lease the pod's PDB (maxUnavailable 100%)
  S->>API: Retry eviction
  API-->>S: Evicted
```

1. The webhook admits the eviction and asks the controller to lease the pod's PDB. The webhook itself never modifies PDBs, which keeps admission fast.
2. The closed PDB rejects this first attempt with `429 TooManyRequests`. Eviction clients such as the cluster autoscaler and `kubectl drain` retry automatically.
3. The controller sets the PDB's `maxUnavailable` to `100%` and records the lease in two annotations: `workloads.gke.io/bypass-owner` (the subject's identity, e.g. `system:serviceaccount:kube-system:cluster-autoscaler`) and `workloads.gke.io/bypass-expiration`.
4. The subject's retry succeeds.

Leases are per pod, so several pods of the same workload can be evicted at the same time, for example when the cluster autoscaler drains a node. While a lease is active, eviction requests for that pod from other allowed subjects are denied. A lease lasts for the pod's termination grace period (30 seconds by default). Once it expires, the controller re-syncs the PDB with the `WorkloadClass`, closing it again if the workload is still outside its disruption window.

> **NOTE:** Lease requests are passed from the webhook to the controller in memory, so the controller manager must run as a single replica (the default).

## Spot Placement

WorkloadClass can also place a workload's Pods on Spot (preemptible) capacity, fall back to On-Demand capacity during a Spot stockout, and move Pods back to Spot once capacity returns. Spot placement is built as a **plugin architecture**: the core WorkloadClass API carries only cloud-agnostic intent, and provider-specific behavior lives in placement plugins. This repository ships the first plugin, `gke-spot-placement`, for [GKE Spot VMs](https://cloud.google.com/kubernetes-engine/docs/concepts/spot-vms).

### Plugin Architecture

**Provider-agnostic intent.** A workload owner describes *what* they want in `WorkloadClass.spec.capacityStrategy`: whether to use Spot, what share of Pods should run on Spot, and whether to wait or fall back to On-Demand during a stockout. None of these fields mention machine types, node labels, or a cloud provider. The same `capacityStrategy` works whether the cluster runs on GKE, another cloud, or on-premises.

**Provider-specific profiles.** *How* to realize that intent on a given platform lives in a separate infrastructure profile resource defined and owned by a plugin, such as `GKESpotPlacementPolicy` for GKE. The `WorkloadClass` points at the profile with `spec.infrastructureProfileRef` (`group`, `kind`, `name`). The `kind` selects the plugin, and the plugin owns everything provider-specific: node labels, compute classes, machine families, capacity signals, and reversion mechanics. Platform teams can publish a few standard profiles and let many WorkloadClasses reference them. Moving a workload to another provider means changing only the `infrastructureProfileRef`, not the `capacityStrategy`.

```mermaid
flowchart LR
  WC["WorkloadClass<br/>capacityStrategy (portable)"] -- infrastructureProfileRef --> P["Infrastructure profile<br/>e.g. GKESpotPlacementPolicy"]
  G["WorkloadClassGuardrail<br/>pluginConstraints.placement[name]"] -.-> PL
  P --> PL["Placement plugin<br/>e.g. gke-spot-placement"]
  PL -- "PlacementPluginAttached, InFallback" --> WC
  PL -- "mutates Pods, evicts for reversion" --> Pods["Workload Pods"]
```

**Plugin contract.** The core WorkloadClass controller has no provider-specific logic: no node labels, capacity signals, or evictions. It coordinates with plugins through `WorkloadClass.status.conditions`, and each controller writes only the conditions it owns:

| Step | Core WorkloadClass controller | Placement plugin |
| --- | --- | --- |
| Attach | Sees `infrastructureProfileRef`, sets `PlacementPluginAttached=False` (`PluginPending`), and holds `PlacementValidated=False` (and the rollup `Validated=False`) until a plugin attaches. Disruption protection (`DisruptionValidated` and Per-Pod PDBs) remains active. | Resolves the referenced profile, validates it against its guardrail constraints, and sets `PlacementPluginAttached=True` (`ProfileResolved`) or `False` (`PluginResolutionFailed`). |
| Place Pods | Not involved. | Its webhook mutates new Pods of WorkloadClasses that reference its profile kind, and ignores the rest. |
| Runtime | Keeps managing disruption windows, maintenance readiness, and PDBs. | Watches provider capacity signals, reports `InFallback`, and runs reversion. |
| Guardrails | Owns `spec.constraints`. Only checks that each `pluginConstraints.placement` entry has a name and that its `parameters` are a JSON object. | Defines and validates the schema of `parameters` in the entry with its name, e.g. `gke-spot-placement`. |

If a WorkloadClass references a profile kind for which no plugin is installed, or a profile that doesn't exist, it stays in `PluginPending` or `PluginResolutionFailed`. Its Pods are then admitted unchanged rather than placed without the profile's rules.

> **NOTE:** Because `capacityStrategy` is portable, the core controller validates it against the portable limits in the `gke-spot-placement` guardrail entry: `enforcementMode`, `minSpotRatio`, and `allowFallbackToOnDemand`.

### The `gke-spot-placement` Plugin

The GKE plugin runs in the same controller manager as the core controller. It is responsible for WorkloadClasses that have a `capacityStrategy` and either reference a `GKESpotPlacementPolicy` or have no `infrastructureProfileRef` at all (in that case GKE defaults apply). Its resources:

| Resource | Scope | Owner | Purpose |
| --- | --- | --- | --- |
| `WorkloadClass` (`spec.capacityStrategy`) | Namespaced | Workload Owner | Portable intent: Spot vs. On-Demand, target Spot percentage, and what to do during a stockout. |
| `GKESpotPlacementPolicy` | Cluster | Platform Engineer | GKE infrastructure profile: Custom Compute Class, allowed fallback machine families, and reversion behavior. One policy can be shared by many WorkloadClasses. |
| `WorkloadClassGuardrail` (`spec.pluginConstraints`) | Cluster | Platform Engineer | Limits on what WorkloadClasses and policies may request, in the `gke-spot-placement` entry. |

Its components:

1. **`GKESpotPlacementPolicyReconciler`** validates each `GKESpotPlacementPolicy` against the guardrails and attaches it to the WorkloadClasses that reference it (`PlacementPluginAttached`).
2. A **mutating Pod webhook** (`/mutate-pod-placement`) runs when a Pod is created. It finds the Pod's best-matching WorkloadClass and adds Spot or On-Demand scheduling constraints. It acts whenever `PlacementValidated=True` (and `PlacementPluginAttached=True` when it references a policy), even if the rollup `Validated=False` due to a disruption validation failure. Otherwise it admits the Pod unchanged.
3. **`GKESpotPlacementReconciler`** watches the workload's Pods and the cluster autoscaler status (`kube-system/cluster-autoscaler-status`). It sets the `InFallback` condition when Spot-targeted Pods are running on On-Demand nodes, and runs reversion when Spot capacity returns.

### 1. Platform Engineer: Add Spot constraints to a Guardrail

Spot constraints go under `spec.pluginConstraints.placement`, in an entry named `gke-spot-placement`:

```yaml
apiVersion: workloads.gke.io/v1
kind: WorkloadClassGuardrail
metadata:
  name: default
spec:
  constraints:
    disruption:
      daysOfWeek:
        - Saturday
        - Sunday
      maxAllowedWindows: 2
      maxNonDisruptionDurationDays: 30
  pluginConstraints:
    placement:
      - name: gke-spot-placement
        parameters:
          enforcementMode: Allowed      # Allowed | Required | Forbidden
          minSpotRatio: "50%"
          fallback:
            allowFallbackToOnDemand: true
            maxFallbackRatio: "25%"     # or an absolute Pod count, e.g. 5
          reversion:
            requiredReversionAction: Active
            maxFallbackDuration: 12h
```

| Parameter | Effect (if omitted: no restriction) |
| --- | --- |
| `enforcementMode` | `Required`: WorkloadClasses must set a `capacityStrategy` with `type: Spot` and a non-zero `spotRatio`. `Forbidden`: WorkloadClasses can't use `type: Spot`, and GKESpotPlacementPolicies fail validation. `Allowed` (default): no restriction. |
| `minSpotRatio` | Minimum `spotRatio` a Spot WorkloadClass may set. |
| `fallback.allowFallbackToOnDemand` | `false` rejects WorkloadClasses with `action: FallbackToOnDemand`. |
| `fallback.maxFallbackRatio` | Caps how many of a WorkloadClass's Pods may run on On-Demand fallback at the same time, as a percentage or a Pod count. When a stockout hits the cap, new Pods are placed on Spot only and stay `Pending` (the WorkloadClass gets a `FallbackBudgetExhausted` event). `0` / `"0%"` disallows fallback. |
| `reversion.requiredReversionAction` | GKESpotPlacementPolicies must use this reversion action. |
| `reversion.maxFallbackDuration` | Upper bound on how long any Pod may stay on fallback. Once a Pod passes it and Spot capacity is available, the Pod is evicted regardless of reversion action or `spotRatio`. Policies with reversion `None`, or with `minDurationOnFallback` above this value, fail validation. |

When several guardrails exist, the most restrictive value wins. The guardrail webhook rejects invalid or contradictory parameters, such as unknown fields, `enforcementMode: Forbidden` with a non-zero `minSpotRatio`, or `requiredReversionAction: None` with `maxFallbackDuration`.

### 2. Platform Engineer: Define a GKESpotPlacementPolicy

```yaml
apiVersion: workloads.gke.io/v1
kind: GKESpotPlacementPolicy
metadata:
  name: gke-t2d-spot            # cluster-scoped
spec:
  customComputeClass: t2d-standard          # optional
  fallbackAllowedMachineFamilies: ["n2d", "e2"]  # optional
  reversion:
    action: Active              # Active | Lazy | None (default)
    minDurationOnFallback: 15m  # optional, Active only
```

| Field | Effect |
| --- | --- |
| `customComputeClass` | Adds the `cloud.google.com/compute-class` nodeSelector to Spot-targeted Pods, unless the Pod already selects a compute class. |
| `fallbackAllowedMachineFamilies` | During fallback, restricts On-Demand nodes to these `cloud.google.com/machine-family` values. Spot nodes of any family remain allowed. |
| `reversion.action` | What happens to fallback Pods once Spot capacity returns (see [Fallback and Reversion](#fallback-and-reversion)). Default: `None`. |
| `reversion.minDurationOnFallback` | Minimum time a Pod must run on fallback before Active reversion evicts it. When omitted, a **5m** floor applies so a wrong capacity signal can't evict the same Pod in a loop. Set `0s` to opt out. Values above `0s` require `action: Active`. |

Check the policy with `kubectl get gkespotpolicy`. The `Validated` column shows whether the policy satisfies the guardrails.

### 3. Workload Owner: Add a Capacity Strategy to a WorkloadClass

```yaml
apiVersion: workloads.gke.io/v1
kind: WorkloadClass
metadata:
  name: checkout-service
  namespace: sample
spec:
  podSelector:
    matchLabels:
      app: checkout-service
  disruptionPolicy:
    allowedDisruptionWindows:
      - name: "weekend-maintenance"
        daysOfWeek:
          - Saturday
          - Sunday
        startTime: "02:00"
        endTime: "06:00"
        timeZone: "America/New_York"
    maxNonDisruptionDurationDays: 7
  capacityStrategy:
    type: Spot                  # Spot (default) | OnDemand
    spotRatio: "80%"            # default "100%"
    action: FallbackToOnDemand  # Fail (default) | FallbackToOnDemand
  infrastructureProfileRef:
    group: workloads.gke.io     # optional, defaults to workloads.gke.io
    kind: GKESpotPlacementPolicy
    name: gke-t2d-spot
```

| Field | Effect |
| --- | --- |
| `capacityStrategy.type` | `Spot` targets Spot capacity. `OnDemand` places every Pod on On-Demand nodes, letting a workload opt out of Spot. |
| `capacityStrategy.spotRatio` | Target share of Pods on Spot (integer percentage). New Pods go to Spot until the Spot share reaches the target, and the rest go On-Demand. For example, at `80%`, 4 of 5 Pods go to Spot. |
| `capacityStrategy.action` | `Fail`: Spot-targeted Pods can only run on Spot nodes and stay `Pending` during a stockout. `FallbackToOnDemand`: Spot-targeted Pods prefer Spot but can schedule on On-Demand nodes when Spot is unavailable. |
| `infrastructureProfileRef` | Optional. References a `GKESpotPlacementPolicy`. Without it, the `capacityStrategy` is applied with GKE defaults: no compute class, no machine-family restriction, and Lazy reversion. A reference to a different profile kind is left to that profile's plugin. |

Opting a single workload out of Spot (rejected if a guardrail sets `enforcementMode: Required`):

```yaml
apiVersion: workloads.gke.io/v1
kind: WorkloadClass
metadata:
  name: payments-ledger
  namespace: sample
spec:
  podSelector:
    matchLabels:
      app: payments-ledger
  capacityStrategy:
    type: OnDemand
```

### Pod Mutations

For each new Pod, the webhook picks a target and adds:

| Target | Mutation |
| --- | --- |
| Spot, `action: Fail` | Toleration `cloud.google.com/gke-spot=true:NoSchedule`, nodeSelector `cloud.google.com/gke-spot: "true"`, and the policy's compute class (if set). |
| Spot, `action: FallbackToOnDemand` | The Spot toleration, a preferred node affinity (weight 100) for `cloud.google.com/gke-spot In [true]`, and the policy's compute class (if set). If `fallbackAllowedMachineFamilies` is set, a required node affinity that allows Spot nodes OR On-Demand nodes of those families. |
| On-Demand | Required node affinity `cloud.google.com/gke-spot DoesNotExist`, with any Spot nodeSelector and toleration removed. |

The Pod's existing required node affinity is preserved: the webhook ANDs its terms with the existing ones rather than replacing them.

### Status and Readiness

```sh
kubectl get workloadclass -n sample
```
```
NAME               MAINTENANCE   CAPACITY   SPOTRATIO   PROFILE        VALIDATED   RESOURCEMGMT   AGE
checkout-service   NotReady      Spot       80%         gke-t2d-spot   True        <none>         5m
```

| Condition | Meaning |
| --- | --- |
| `DisruptionValidated` | `True` when `spec.disruptionPolicy` passes all disruption guardrails (or overlap-only `SelectorOverlap` keeps PDBs enforced). Gates Per-Pod PDB management, `DisruptionWebhook` enforcement, and Spot reversion evictions. |
| `PlacementValidated` | `True` when `spec.capacityStrategy` passes placement guardrails and, if `infrastructureProfileRef` is set, the plugin has attached. Set only when `capacityStrategy` or `infrastructureProfileRef` is configured. Gates Pod placement webhook mutation and `InFallback` tracking. |
| `PlacementPluginAttached` | `True` (`ProfileResolved`) once the referenced policy exists and passes the guardrails. `False` with `PluginPending` (no plugin controller has attached it yet) or `PluginResolutionFailed` (policy not found or invalid). Not set when there is no `infrastructureProfileRef`. |
| `Validated` | Rollup of `DisruptionValidated`, `PlacementValidated`, and `ResourceManagementValidated` (see [Resource Management](#resource-management)), shown by the `VALIDATED` printer column. A placement/plugin failure sets `Validated=False` without opening Per-Pod PDBs, and a disruption failure sets `Validated=False` without stopping Pod placement mutation. |
| `InFallback` | `True` (`FallbackActive`) while any Spot-targeted Pod is running on an On-Demand node. Pods placed On-Demand on purpose to meet `spotRatio` don't count. |

If the WorkloadClass isn't ready, `kubectl describe workloadclass checkout-service -n sample` shows the guardrail violation or policy problem in the condition message.

### Fallback and Reversion

When `action: FallbackToOnDemand` is set and Spot capacity runs out, Spot-targeted Pods land on On-Demand nodes and the WorkloadClass reports `InFallback=True`. Once Spot capacity is available again (a Spot node group in `cluster-autoscaler-status` is healthy and not in backoff), the policy's `reversion.action` decides what happens to those fallback Pods:

| Action | Behavior |
| --- | --- |
| `Active` | Evicts fallback Pods (oldest first) that have been on fallback for at least `minDurationOnFallback`, until the Spot share reaches `spotRatio` again. Their controllers recreate them, and the webhook targets Spot. |
| `Lazy` | Leaves running fallback Pods alone. New or recreated Pods target Spot again. |
| `None` (default) | Once a workload falls back, all new and recreated Pods are placed On-Demand. Guardrail `maxFallbackRatio` doesn't apply, so the workload isn't left split between On-Demand Pods and `Pending` Spot Pods. |

Reversion evictions go through the Eviction API, so they respect PodDisruptionBudgets and the WorkloadClass's `disruptionPolicy`. Reversion evictions pause while `DisruptionValidated=False` (when Per-Pod PDBs fail open to `100%`), while `InFallback` status tracking continues whenever `PlacementValidated=True`. Outside an allowed disruption window, evictions wait for the next window. Pods without a controller owner are never evicted. A guardrail `maxFallbackDuration` applies under any action: past that limit, a fallback Pod is evicted even if the `spotRatio` target is already met.

### Try It Out

After applying the guardrail, policy, and WorkloadClass above, create a Deployment whose Pods match the selector and inspect the scheduling constraints the webhook added:

```sh
kubectl create deployment checkout-service -n sample --image=registry.k8s.io/pause:3.9 --replicas=5
kubectl get pods -n sample -l app=checkout-service \
  -o custom-columns='NAME:.metadata.name,NODE:.spec.nodeName,SELECTOR:.spec.nodeSelector,TOLERATIONS:.spec.tolerations[*].key'
kubectl get pod -n sample -l app=checkout-service -o jsonpath='{.items[0].spec.affinity.nodeAffinity}'
```

> **NOTE:** `kubectl create deployment` labels the Pods `app=checkout-service`, which matches the WorkloadClass selector. Pods in `kube-system`, `cert-manager`, and `workload-class-system` are never mutated. The cluster needs a Spot node pool (or a compute class that provisions Spot nodes) for Spot-targeted Pods to schedule.


## Resource Management

A `WorkloadClass` can also describe how the workloads it governs scale horizontally and how their containers are sized, so that workload owners don't need a HorizontalPodAutoscaler (HPA) and a VerticalPodAutoscaler (VPA) for every Deployment and StatefulSet. The optional `spec.resourceManagement` field has two parts, and either can be set on its own:

- **`autoscaling`**: the controller creates and owns one HPA for each governed workload.
- **`rightsizing`**: the controller creates and owns one VPA for each governed workload. Rightsizing needs the [VerticalPodAutoscaler](https://github.com/kubernetes/autoscaler/tree/master/vertical-pod-autoscaler) to be installed on the cluster.

Platform engineers bound what classes may request with `spec.constraints.resourceManagement` in a `WorkloadClassGuardrail`. Jobs and CronJobs aren't covered.

### How It Works

```mermaid
flowchart LR
  G["WorkloadClassGuardrail<br/>constraints.resourceManagement"] -.-> WCC["WorkloadClass controller"]
  WC["WorkloadClass<br/>resourceManagement"] --> WCC
  WCC -- "ResourceManagementValidated" --> WC
  WC --> WAC["Workload autoscaling controller"]
  W["Deployment or StatefulSet"] --> WAC
  WAC -- "owns" --> HPA["HorizontalPodAutoscaler"]
  WAC -- "owns" --> VPA["VerticalPodAutoscaler"]
```

1. The WorkloadClass controller validates `resourceManagement` against all guardrails, with the strictest value winning, and writes the `ResourceManagementValidated` condition. Resource management errors are included in the overall `Validated` rollup, but never affect `DisruptionValidated` or `PlacementValidated`, so they never turn off PDB protection or Pod placement.
2. The workload autoscaling controller reconciles each Deployment and StatefulSet. It finds the workload's best-match `WorkloadClass` for its **Pod template**, with the same precedence as for Pods: the namespace's enforced class, otherwise the most specific `podSelector`, with the oldest class winning ties. Matching on the template gives one answer for the whole workload, even during a rollout or when it's scaled to zero.
3. If that class has a current, passing `ResourceManagementValidated` condition (`True`, or `False` only because of `SelectorOverlap`), the controller creates or updates the workload's HPA and VPA, with the workload as their controller owner. If the condition is failing, or no class with `resourceManagement` governs the workload, the controller deletes them: the workload keeps its replica count and container sizes, and nothing scales or resizes it until the class is valid again. While the condition catches up with an edit of the class, the autoscalers are left as they are.

### 1. Platform Engineer: Add Resource Management Constraints to a Guardrail

```yaml
apiVersion: workloads.gke.io/v1
kind: WorkloadClassGuardrail
metadata:
  name: resource-management
spec:
  constraints:
    disruption:
      maxNonDisruptionDurationDays: 30
    resourceManagement:
      allowedRightsizingModes: ["Off", Recommend, OnCreate, Auto]
      allowedUpdateStrategies: [InPlacePreferred]
      maxReplicas: 100
      allowedAutoscalingProfiles: [Balanced, Conservative]
      allowedMetricTypes: [Resource, Pods, External]
      containerBounds:
        min: {cpu: 10m, memory: 32Mi}
        max: {cpu: "16", memory: 64Gi}
```

| Constraint | Effect (if omitted: no restriction) |
| --- | --- |
| `allowedRightsizingModes` | Rightsizing modes that classes may use, for example no `Auto` during a pilot. |
| `allowedUpdateStrategies` | Update strategies that classes may use with the `Auto` mode. `InPlacePreferred` alone can still recreate a Pod. |
| `maxReplicas` | Upper limit on any class's `autoscaling.replicas.max`. |
| `allowedAutoscalingProfiles` | Autoscaling profiles that classes may use. |
| `allowedMetricTypes` | HPA metric types that classes may use (`Resource`, `Pods`, `ContainerResource`, `External`), for example no `External`. `Object` isn't accepted, because classes never allow `Object` metrics. |
| `containerBounds.min`, `containerBounds.max` | Widest per-container range that rightsizing may use. A class's `bounds` must sit inside it, and it applies where a class sets none. |

When several guardrails exist, the strictest value wins: the allowed lists are intersected, the lowest `maxReplicas` applies, and `containerBounds` keeps, per resource, the highest minimum and the lowest maximum. Lists that don't overlap, or a maximum below the matching minimum, are reported as a guardrail conflict on the classes that use them. Constraints only apply to the parts of `resourceManagement` that a class uses: `allowedUpdateStrategies` only applies in `Auto` mode, and `containerBounds` doesn't apply in `Off` mode.

### 2. Workload Owner: Add Resource Management to a WorkloadClass

```yaml
apiVersion: workloads.gke.io/v1
kind: WorkloadClass
metadata:
  name: web-services
  namespace: shop
spec:
  podSelector:
    matchLabels:
      tier: web
  resourceManagement:
    autoscaling:
      replicas:
        min: 2
        max: 20
      metrics:
        - type: Resource
          resource:
            name: cpu
            target: {type: Utilization, averageUtilization: 60}
      profile: Balanced
    rightsizing:
      mode: Recommend
      resources: [cpu, memory]
      updateStrategy: InPlacePreferred
      excludeContainers: [istio-proxy]
      bounds:
        min: {cpu: 100m, memory: 128Mi}
        max: {cpu: "4", memory: 8Gi}
```

Fields under `spec.resourceManagement.autoscaling`:

| Field | Default | Effect |
| --- | --- | --- |
| `replicas.min` | `1` | Minimum replicas for each governed workload. |
| `replicas.max` | Required | Maximum replicas for each governed workload. |
| `metrics` | Required | What to scale on: the upstream `autoscaling/v2` metric list, copied into each HPA as written. `Object` metrics are rejected, because they name one specific object. |
| `profile` | `Balanced` | How quickly to scale up and down: `Responsive`, `Balanced`, or `Conservative` (see [Autoscaling Profiles](#autoscaling-profiles)). |

Fields under `spec.resourceManagement.rightsizing`:

| Field | Default | Effect |
| --- | --- | --- |
| `mode` | `Recommend` | `Off`: no rightsizing. `Recommend`: recommendations only. `OnCreate`: apply sizes only when Pods are created. `Auto`: also apply sizes to running Pods. |
| `resources` | `[cpu, memory]` | Resources to rightsize: `cpu`, `memory`, or both. |
| `updateStrategy` | `InPlacePreferred` | How `Auto` applies a new size to a running Pod. `InPlacePreferred` resizes the Pod in place when it can, and recreates it when it can't. `Recreate` always recreates it. |
| `excludeContainers` | None | Names of the containers that rightsizing leaves alone, such as sidecars. Each entry must be a container name, so `"*"` isn't accepted. |
| `bounds.min`, `bounds.max` | Guardrail `containerBounds` | Per-container floor and ceiling for the `cpu` and `memory` sizes that rightsizing sets. |

> **NOTE:** Quote `"Off"` in YAML (`mode: "Off"`). Unquoted, YAML reads `Off` as the boolean `false`, which the API server rejects.

The CRD schema rejects malformed specs, such as `replicas.min` above `replicas.max`, an `Object` metric, a negative `bounds` quantity, or a `bounds.min` above the matching `bounds.max`.

### Autoscaling Profiles

Each profile maps to a fixed HPA `behavior`. `Balanced` is the upstream HPA default, so it changes nothing for workloads that don't pick a profile.

| Profile | Scale up | Scale down |
| --- | --- | --- |
| `Responsive` | No stabilization window. Up to 4 Pods or 100% every 15s, whichever is more. | 60s stabilization window. Up to 100% every 15s. |
| `Balanced` (default) | No stabilization window. Up to 4 Pods or 100% every 15s, whichever is more. | 300s stabilization window. Up to 100% every 15s. |
| `Conservative` | 60s stabilization window. Up to 50% every 60s. | 600s stabilization window. Up to 10% every 60s. |

### Rightsizing Modes

| `rightsizing` | VPA `updatePolicy.updateMode` |
| --- | --- |
| `mode: "Off"` | No VPA. Any managed VPA is deleted. |
| `mode: Recommend` (default) | `Off`: VPA only writes recommendations to its status. |
| `mode: OnCreate` | `Initial` |
| `mode: Auto`, `updateStrategy: InPlacePreferred` | `InPlaceOrRecreate`, or `Recreate` on a VPA that doesn't support it |
| `mode: Auto`, `updateStrategy: Recreate` | `Recreate` |

The VPA's `"*"` container policy controls the rightsized resources, with `minAllowed` and `maxAllowed` taken from `bounds`, or else from the guardrail `containerBounds`. Each excluded container gets its own policy with `mode: Off`. `controlledValues` keeps the VPA default (`RequestsAndLimits`).

### Scaling On and Rightsizing the Same Resource

Rightsizing changes a container's request, and autoscaling on utilization measures usage against that request, so the two would fight. When `autoscaling.metrics` targets the utilization of a resource (a `Resource` or `ContainerResource` metric with `target.type: Utilization`), that resource is left out of rightsizing, and the class stays valid. If no resource is left, no VPA is created, and a `RightsizingSkipped` event is recorded on the class. In the example above, memory is rightsized, and CPU isn't.

A platform that coordinates the HPA and VPA for a resource lifts this rule. On GKE, HPA Rightsizing coordinates CPU, so run the controller with `--coordinated-hpa-vpa-resources=cpu` to rightsize CPU too. The `WorkloadClass` API stays provider-agnostic: only the controller deployment changes.

### Ownership and Precedence

- **Names:** each managed object is named `wc-<kind>-<workload name>`, for example `wc-deployment-web` for both the HPA and the VPA, and truncated with a hash suffix when too long.
- **Labels:** managed objects carry `workloads.gke.io/managed-by: workload-class` and `workloads.gke.io/workload-class: <class name>`.
- **Owner:** the workload is the controller owner, so deleting the workload deletes its HPA and VPA. When the workload's best-match class changes, the next reconcile updates the label and spec in place.
- **User autoscalers win:** if an HPA or VPA without the managed-by label targets a workload, the controller creates no object of that kind for it (and deletes its own, if any), and records a `UserAutoscalerPresent` event on the workload. It takes over again when the user's object is removed. To customize a single workload, create your own HPA or VPA for it; the controller reverts edits to the objects it manages.

> **NOTE:** As with any HPA, leave `spec.replicas` out of the manifests of autoscaled workloads, so that GitOps tools or `kubectl apply` don't fight the HPA over the replica count.

### VerticalPodAutoscaler Prerequisites

- The controller detects VPA at startup, so restart it after installing VPA. Without VPA, autoscaling still works and the class stays valid, but `ResourceManagementValidated` says "VPA is not installed; rightsizing is not applied", and a `VPANotInstalled` event is recorded on classes that enable rightsizing.
- `InPlacePreferred` uses VPA's `InPlaceOrRecreate` update mode. It needs VPA 1.4 or later (VPA 1.4 also needs its `InPlaceOrRecreate` feature gate, which is on by default from VPA 1.5) and in-place Pod resize on the cluster (on by default since Kubernetes 1.33). On an older VPA, the controller falls back to `Recreate` and records an `InPlaceUnsupported` event on the class.

### Interaction with Disruption Windows

VPA evicts Pods in `Recreate` mode, and in `InPlaceOrRecreate` mode when an in-place resize isn't possible. Those evictions go through the disruption webhook and the Per-Pod PDBs, so outside a disruption window they're blocked like any other eviction: rightsizing respects the same windows as maintenance. In-place resizes use the `pods/resize` subresource, which isn't an eviction, so the disruption webhook doesn't gate them.

To let VPA evict Pods at any time, add the VPA updater's service account to `allowedDisruptionsOutsideOfWindow` (see [Leasing for Allowed Subjects](#leasing-for-allowed-subjects)):

```yaml
spec:
  disruptionPolicy:
    allowedDisruptionsOutsideOfWindow:
      - kind: ServiceAccount
        name: vpa-updater
        namespace: kube-system
```

### Controller Flags

| Flag | Default | Effect |
| --- | --- | --- |
| `--enable-resource-management` | `true` | Registers the workload autoscaling controllers. Set it to `false` to turn the feature off without a rollback. Existing managed autoscalers are then left in place. |
| `--coordinated-hpa-vpa-resources` | Empty | Comma-separated resources (`cpu`, `memory`) for which the platform coordinates the HPA and VPA. On GKE, set it to `cpu`. |

With Helm, add the flags to `manager.args` in the chart values.

### Status and Observability

```sh
kubectl get workloadclass -n shop
```
```
NAME           MAINTENANCE   CAPACITY   SPOTRATIO   PROFILE   VALIDATED   RESOURCEMGMT   AGE
web-services   Ready         <none>     <none>      <none>    True        True           5m
```

| Signal | Where | Meaning |
| --- | --- | --- |
| `ResourceManagementValidated` | WorkloadClass condition (`RESOURCEMGMT` column) | `resourceManagement` passed spec and guardrail validation. Set only when `resourceManagement` is configured. |
| `AutoscalerApplied` | Workload event | The controller created or updated a managed HPA or VPA. |
| `UserAutoscalerPresent` | Workload event | A user-created HPA or VPA targets the workload, so the controller doesn't create one. |
| `RightsizingSkipped` | WorkloadClass event | No resource is left to rightsize, because autoscaling targets their utilization. |
| `InPlaceUnsupported` | WorkloadClass event | The installed VPA doesn't support `InPlaceOrRecreate`, so `InPlacePreferred` falls back to `Recreate`. |
| `VPANotInstalled` | WorkloadClass event | The class enables rightsizing, but VPA isn't installed. |
| `workloadclass_managed_autoscalers{kind}` | Controller metric | Number of managed HPAs and VPAs. |

If a class isn't applied, `kubectl describe workloadclass web-services -n shop` shows the guardrail violation in the `ResourceManagementValidated` message.

### Try It Out

Apply the sample guardrail and class, which lives in its own `resource-management-sample` namespace, then create a Deployment whose Pods match its selector:

```sh
kubectl apply -f config/samples/workloadclassguardrail_resource_management_sample.yaml
kubectl apply -f config/samples/workloadclass_resource_management_sample.yaml
kubectl apply -n resource-management-sample -f - <<EOF
apiVersion: apps/v1
kind: Deployment
metadata:
  name: web
spec:
  selector:
    matchLabels: {tier: web}
  template:
    metadata:
      labels: {tier: web}
    spec:
      containers:
        - name: app
          image: registry.k8s.io/pause:3.9
          resources:
            requests: {cpu: 100m, memory: 128Mi}
EOF
kubectl get hpa,vpa -n resource-management-sample
```
```
NAME                                                    REFERENCE        TARGETS              MINPODS   MAXPODS   REPLICAS   AGE
horizontalpodautoscaler.autoscaling/wc-deployment-web   Deployment/web   cpu: <unknown>/60%   2         20        2          10s

NAME                                                         MODE   CPU   MEM   PROVIDED   AGE
verticalpodautoscaler.autoscaling.k8s.io/wc-deployment-web   Off                           10s
```

The VPA rightsizes memory only, because the HPA scales on CPU utilization. CPU metrics need [metrics-server](https://github.com/kubernetes-sigs/metrics-server), which GKE runs by default.

## Relationship to Upstream `scheduling.k8s.io` `Workload`

`WorkloadClass` and upstream `scheduling.k8s.io` `Workload` (KEP-4671) address orthogonal layers of workload management:

- **`scheduling.k8s.io` `Workload`** models a **runtime scheduling unit and pod-group topology**, such as gang scheduling constraints for batch and AI jobs, and gang disruption policies that define *what unit* must be disrupted together.
- **`WorkloadClass`** defines **operational maintenance and disruption policies**: *when* and *under what organizational guardrails* disruptions are allowed, such as time-zone-aware maintenance windows, minimum initial run durations, and `maxNonDisruptionDurationDays`.

The two APIs are complementary: `Workload` governs pod-group scheduling and gang disruption scope, while `WorkloadClass` governs temporal readiness and guardrail enforcement for maintenance disruptions.

## Getting Started

### Prerequisites
- go version v1.24.6+
- docker version 17.03+.
- kubectl version v1.11.3+.
- Access to a Kubernetes v1.11.3+ cluster.
- cert-manager version v1.x (required for webhooks).

### For Developers: Deploy using Make

> **NOTE:** Our GitHub Actions workflow automatically builds and pushes the controller image to `ghcr.io/gke-labs/workload-class` on every push to `main`. You only need to build locally if you are testing uncommitted changes.

**Install the CRDs into the cluster:**

```sh
make install
```

**Deploy the Manager to the cluster using the public image:**

```sh
make deploy IMG=ghcr.io/gke-labs/workload-class:latest
```

*(If you are testing local code changes, you can optionally build and push your own image first using `make docker-build docker-push IMG=<your-registry>/workload-class:dev` and then deploy with that `IMG`.)*

> **NOTE**: If you encounter RBAC errors, you may need to grant yourself cluster-admin
privileges or be logged in as admin.

**Create instances of your solution**
You can apply the samples (examples) from the config/sample:

```sh
kubectl apply -k config/samples/
```

>**NOTE**: Ensure that the samples have default values to test it out.

### For Developers: Uninstall using Make
**Delete the instances (CRs) from the cluster:**

```sh
kubectl delete -k config/samples/
```

**Delete the APIs(CRDs) from the cluster:**

```sh
make uninstall
```

**UnDeploy the controller from the cluster:**

```sh
make undeploy
```

## For Users: Deploying to GKE with `kubectl`

This section guides you through creating a GKE cluster and deploying the Workload Class controller and resources using `gcloud` and `kubectl` directly, using our pre-built public container image.

### 1. Create a GKE Cluster

Create a GKE Standard cluster to run your workloads:

```sh
gcloud container clusters create workload-class-demo \
    --region us-central1 \
    --num-nodes 3 \
    --project YOUR_PROJECT_ID
```

After creation, ensure your `kubectl` is configured to connect to the cluster:
```sh
gcloud container clusters get-credentials workload-class-demo \
    --region us-central1 \
    --project YOUR_PROJECT_ID
```
*(Note: Adjust the region and project ID as necessary.)*

### 2. Install cert-manager

The controller's webhooks require `cert-manager` to provision certificates. Install it on your cluster:

```sh
kubectl apply -f https://github.com/cert-manager/cert-manager/releases/download/v1.20.2/cert-manager.yaml
```

Wait for the cert-manager pods to be up and running:
```sh
kubectl wait --for=condition=ready pod -l app.kubernetes.io/instance=cert-manager -n cert-manager --timeout=300s
```

### 3. Deploy the Controller

Deploy the controller directly from the official release bundle. This configuration is already set to automatically pull the latest image from our [public GitHub Container Registry package](https://github.com/gke-labs/workload-class/pkgs/container/workload-class).

Apply the configuration to your cluster:

```sh
kubectl apply -f https://raw.githubusercontent.com/gke-labs/workload-class/main/dist/install.yaml
```

### 4. Create the Guardrail and Workload Class

Once the controller is running, you can create the guardrail and workload class resources.

Apply the sample guardrail:
```sh
kubectl apply -f https://raw.githubusercontent.com/gke-labs/workload-class/main/config/samples/workloads_v1_workloadclassguardrail.yaml
```

Apply a sample namespace:
```sh
kubectl apply -f https://raw.githubusercontent.com/gke-labs/workload-class/main/config/samples/sample_namespace.yaml
```

Apply the sample workload class:
```sh
kubectl apply -f https://raw.githubusercontent.com/gke-labs/workload-class/main/config/samples/workloads_v1_workloadclass.yaml
```

Alternatively, you can apply all samples (including the test namespace and dummy deployment) directly via Kustomize:
```sh
kubectl apply -k https://github.com/gke-labs/workload-class/config/samples\?ref\=main
```

## Project Distribution

Following the options to release and provide this solution to the users.

### By providing a bundle with all YAML files

**1. Build the installer for the image built and published in the registry:**

```sh
make build-installer IMG=ghcr.io/gke-labs/workload-class:latest
```

**NOTE:** The makefile target mentioned above generates an `install.yaml`
file in the dist directory. This file contains all the resources built
with Kustomize, which are necessary to install this project without its
dependencies.

**2. Using the installer**

Users can just run `kubectl apply -f <URL for YAML BUNDLE>` to install
the project, i.e.:

```sh
kubectl apply -f https://raw.githubusercontent.com/gke-labs/workload-class/main/dist/install.yaml
```

### By providing a Helm Chart

1. Build the chart using the optional helm plugin

```sh
kubebuilder edit --plugins=helm/v2-alpha
```

2. See that a chart was generated under 'dist/chart', and users
can obtain this solution from there.

**NOTE:** If you change the project, you need to update the Helm Chart
using the same command above to sync the latest changes. Furthermore,
if you create webhooks, you need to use the above command with
the '--force' flag and manually ensure that any custom configuration
previously added to 'dist/chart/values.yaml' or 'dist/chart/manager/manager.yaml'
is manually re-applied afterwards.

## Contributing

We welcome contributions! Please see [docs/contributing.md](docs/contributing.md) for more information.
We follow [Google's Open Source Community Guidelines](https://opensource.google.com/conduct/).

**NOTE:** Run `make help` for more information on all potential `make` targets. More information can be found via the [Kubebuilder Documentation](https://book.kubebuilder.io/introduction.html).

## License

This project is licensed under the [Apache 2.0 License](LICENSE).

