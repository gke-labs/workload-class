# Code Review Style Guide

This guide defines the review standards for the Workload Class controller and admission webhooks. Focus on correctness, cluster safety, API invariants, and maintainability rather than stylistic nitpicks already enforced by `golangci-lint`.

## 1. Controllers and Reconciliation Safety

- **Idempotency and conflict safety:** Reconcilers must be safe to re-run at any point. Status updates and managed resource mutations should handle optimistic concurrency conflicts cleanly (re-fetching and retrying on conflict rather than failing or silently dropping updates).
- **Status and condition consistency:**
  - Use `metav1.Condition` with accurate `ObservedGeneration` matching `obj.Generation`.
  - When a `WorkloadClass` fails guardrail validation (`Validated=False`), fail open: open managed PDBs (`maxUnavailable: 100%`) rather than leaving them closed or deleting protection unexpectedly, and skip policy blocking in webhooks.
  - Preserve `PlacementPluginAttached` generation-matching guarantees before placement controllers or webhooks act on an infrastructure profile.
- **Cache vs. live reads:** Verify whether a read uses the cached manager client or `APIReader`, and respect the scoped informer cache in `cmd/main.go` (do not broaden watches or list cluster-wide resources unnecessarily).
- **Deterministic resolution and ordering:** Pod-to-`WorkloadClass` matching must agree across controllers and webhooks (namespace `workloads.gke.io/enforced-class` label, then selector specificity, then oldest `creationTimestamp` and lexicographical name). Sort condition messages and event lists so reconciles do not churn on map or cache iteration order.
- **No hot requeue loops:** Requeue with bounded, computed delays (e.g. next window boundary or overdue deadline) rather than spinning on unchanged state.

## 2. PodDisruptionBudgets and Disruption Safety

- **User PDB coexistence:** Respect `UserPDBPolicy` guardrails and step aside cleanly when a user-created PDB covers governed Pods so Kubernetes eviction does not deadlock on multiple matching PDBs.
- **Per-Pod and Group PDB lifecycle:**
  - Verify `unhealthyPodEvictionPolicy` defaults (`AlwaysAllow` when open) and ensure `minAvailable` / `maxUnavailable` are mutually exclusive (clear the opposing field when toggling).
  - For `disruptionUnit: Group`, verify gang-level PDB selectors, disruption budgets, and cleanup do not orphan PDBs or block unrelated Pods.
  - For async bypass leases (`PendingLeaseTracker`), verify the disruption webhook stays read-only, rejects unauthorized identities, and expires `workloads.gke.io/bypass-owner` / `workloads.gke.io/bypass-expiration` annotations reliably.
- **Temporal window and time-zone math:** Verify `daysOfWeek`, `startTime`, `endTime`, and `timeZone` are evaluated in the window's IANA time zone (rejecting `Local`), cross-midnight windows anchor to their start day, and unset `maxNonDisruptionDurationDays` (`0`) is never treated as overdue.
- **Cluster Autoscaler annotations:** Changes to `safe-to-evict` lifecycle management must not overwrite unrelated user annotations or leave Pods stuck un-evictable when a window opens or a class is removed.

## 3. Admission Webhooks and Security

- **Webhook failure modes and scoping:**
  - Check `failurePolicy`, `timeoutSeconds`, `sideEffects: None`, and `namespaceSelector` (excluding `kube-system`, `cert-manager`, and the controller's own namespace) consistently across `config/webhook/`, `config/default/`, and `dist/chart/templates/webhook/`.
  - `WorkloadClassGuardrail` validation must warn rather than block creation/update of guardrails when existing `WorkloadClass` objects are non-compliant, and respect `emergencyOverride` semantics.
  - `PodPlacementDefaulter` must fail open on transient errors and never mutate Pods in excluded system namespaces.
- **RBAC least privilege:** Changes to `+kubebuilder:rbac` markers must grant only the minimum API groups, resources, and verbs needed. Flag wildcards (`*`), `secrets`, `pods/exec`, or privilege-escalation verbs.
- **Spot and reservation placement:** Verify preference ordering (`Spot > Reservation > On-Demand`), `MaxFallbackRatio` enforcement, `FallbackReservationPolicy` matching (skipping `InFallback` / Spot reversion on matching reservation nodes), and `minDurationOnFallback` protection against eviction thrashing.

## 4. Generated Manifests, Helm Chart, and CI

- **Generated artifacts in sync:** API or marker edits under `api/` or `internal/` must keep `api/v1/zz_generated.deepcopy.go`, `config/crd/bases/`, `config/rbac/role.yaml`, `config/webhook/manifests.yaml`, and `dist/install.yaml` in sync (`make manifests generate build-installer`).
- **Helm CRD template guards:** Mirroring CRD updates into `dist/chart/templates/crd/` must preserve Helm template guards (`{{- if .Values.crd.enable }}`, `{{- if .Values.crd.keep }}`, `{{- end }}`). Flag any edit that strips those guards.
- **GitHub Actions security:** Workflows should follow least-privilege `permissions:` and pin third-party actions to full 40-character commit SHAs with version comments.

## 5. Go Quality, Logging, and Tests

- **Error handling:** Never silently swallow errors (`_ = err`). Wrap errors with context (`fmt.Errorf("...: %w", err)`), and check `apierrors.IsNotFound` / `apierrors.IsConflict` explicitly.
- **Kubernetes logging conventions:** Start log messages with a capital letter, omit trailing periods, use past tense for errors (`"Failed to update PodDisruptionBudget"`), and pass balanced structured key-value pairs.
- **Test coverage:** Behavioral changes and bug fixes must include unit or envtest coverage exercising both happy paths and negative/edge cases (nil pointers, missing/invalid fields, conflict retries, boundary timestamps). Flag weakened assertions or deleted tests without a stated reason.
