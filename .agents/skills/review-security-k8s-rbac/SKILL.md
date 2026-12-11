---
name: review-security-k8s-rbac
description: Reviews Kubernetes RBAC manifests, Helm RBAC templates, and Kubebuilder RBAC markers for least-privilege violations and privilege escalation risks.
---

# Task

Review Kubernetes RBAC configurations (`Role`, `ClusterRole`, `RoleBinding`, `ClusterRoleBinding`, `+kubebuilder:rbac` markers, and Helm RBAC templates) for least-privilege violations and privilege escalation risks.

## Where to Check

- `+kubebuilder:rbac` markers in `internal/controller/` and `internal/webhook/`
- Generated manifests in `config/rbac/` and `dist/install.yaml`
- Helm templates in `dist/chart/templates/rbac/`
- Any RBAC fixtures in `config/samples/` or `test/`

## Checks

### 1. Global and Default Principals

- **Default groups and users:** Flag non-default bindings for `system:anonymous`, `system:unauthenticated`, `system:authenticated`, or `system:masters`.
- **Broad service accounts:** Flag bindings targeting `system:serviceaccounts` or `system:serviceaccounts:<namespace>`.
- **Cluster-admin:** Flag `cluster-admin` bindings to broad or unauthenticated principals.
- **System roles:** Flag `delete` or `update` permissions on `system:`-prefixed roles or bindings.
- **Missing namespaces:** Flag `ClusterRoleBinding` subjects of kind `ServiceAccount` that omit `namespace`.

### 2. Privilege Escalation and Policy Bypasses

- **RBAC and CSR:** Flag `bind`, `escalate`, `create`, `update`, or `patch` on `rbac.authorization.k8s.io`, and `create`/`update` on `certificatesigningrequests` or `certificatesigningrequests/approval`.
- **Webhooks and CRDs:** Flag `create`, `update`, or `patch` on `mutatingwebhookconfigurations`, `validatingwebhookconfigurations`, or `customresourcedefinitions`.
- **Auth probing:** Flag `create` on `tokenreviews` or `subjectaccessreviews` unless specifically required for metrics/webhook authentication filters.
- **Policy bypass:** Flag `update`/`patch` on `namespaces` (can bypass Pod Security Admission or namespace-enforced class labels) or modification access to `networkpolicies`.

### 3. Role and Binding Design

- **Wildcards:** Flag `*` in `apiGroups`, `resources`, or `verbs`, and flag `deletecollection` (bulk-deletion risk).
- **Escalation verbs:** Flag `escalate`, `bind`, or `impersonate`.
- **Over-scoped bindings:** Flag `ClusterRole`/`ClusterRoleBinding` grants where a namespace-scoped `Role`/`RoleBinding` suffices (for example, leader election leases or single-namespace ConfigMaps).
- **Self-modification:** Flag roles allowing controller pods to modify their own `ServiceAccount`, bindings, or deployment spec.

### 4. Sensitive Resources and Controller-Specific Grants

- **Highly sensitive resources:** Flag access to `secrets`, `pods/exec`, `pods/portforward`, `pods/attach`, or `nodes/proxy` unless strictly scoped with `resourceNames` and justified by the change.
- **Secret harvesting:** Flag `list` or `watch` on `secrets`.
- **Pod and status mutations:** Verify `pods` `update`/`patch` and `pods/eviction` `create` are strictly required by the controller paths being changed, and flag `pods/ephemeralcontainers` or unnecessary `/status` write grants on core resources.
- **ConfigMap scope:** Where a controller reads a specific ConfigMap (such as `kube-system/cluster-autoscaler-status`), check whether read scope and informer caches stay tightly bounded rather than expanding to cluster-wide ConfigMap writes.
- **Manifest parity:** Verify changes to `+kubebuilder:rbac` markers stay in sync across `config/rbac/role.yaml`, `dist/chart/templates/rbac/`, and `dist/install.yaml`.

## Output

Report findings ordered by severity (`BLOCKER` / `HIGH` / `MEDIUM` / `LOW`), each with `file:line`, the excessive permission or escalation path, a concrete abuse or blast-radius scenario, and the minimal least-privilege alternative.
