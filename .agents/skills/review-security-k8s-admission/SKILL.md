---
name: review-security-k8s-admission
description: Reviews Kubernetes admission webhooks, policies, and webhook handlers for bypass, DoS, mutation, and scoping vulnerabilities.
---

# Task

Review Kubernetes admission control configurations (`ValidatingWebhookConfiguration`, `MutatingWebhookConfiguration`, `ValidatingAdmissionPolicy`, `MutatingAdmissionPolicy`) and their Go webhook handlers for bypass, denial-of-service, mutation, and scoping vulnerabilities.

## Where to Check

- Webhook handlers in `internal/webhook/` and registration in `cmd/main.go`
- Generated manifests in `config/webhook/manifests.yaml`, patches in `config/default/`, and `dist/install.yaml`
- Helm templates in `dist/chart/templates/webhook/`

## Checks

### 1. Failure Modes and Denial of Service

- **Fail-open vs. fail-closed tradeoffs:** Scrutinize `failurePolicy` for each webhook against its cluster impact:
  - Flag `failurePolicy: Fail` on cluster-wide `pods` (`CREATE`) or `pods/eviction` (`CREATE`) webhooks when paired with missing system-namespace exclusions or slow/blocking external calls (can deadlock cluster control-plane recovery or node drains).
  - Flag `failurePolicy: Ignore` on security-critical guardrail enforcement when a webhook crash or timeout would silently allow bypassing the policy; document the explicit tradeoff when `Ignore` is chosen intentionally (for example, advisory or fail-open policies).
- **Timeouts:** Flag missing or excessive `timeoutSeconds` (such as 30s) that can exhaust API server admission connections during controller stalls. Prefer bounded timeouts (for example, 5s–10s).
- **Read-only admission invariant:** Verify validating webhooks (such as `/validate-disruption` and `/validate-policy-v1-poddisruptionbudget`) do not perform blocking API writes during admission; mutating cluster state inside a validating webhook breaks `sideEffects: None` and risks recursion or timeouts.

### 2. Scope Evasion and System Namespace Protection

- **Namespace exclusions:** Check `namespaceSelector` consistently across `config/default/`, `dist/install.yaml`, and `dist/chart/templates/webhook/`. Ensure system namespaces (`kube-system`, `cert-manager`, and the controller's own release namespace) are excluded where needed to prevent self-deadlock, while flagging overly broad exemptions that let workload namespaces evade policy via user-controlled labels.
- **Object selectors and matching rules:** Verify `rules` (`apiGroups`, `apiVersions`, `operations`, `resources`) match only the intended resources and subresources (for example, `pods/eviction` vs. `pods`).
- **Identity and subject matching:** When a webhook exempts authorized identities (such as `allowedDisruptionsOutsideOfWindow`), verify strict matching of `Kind`, `Name`, and `Namespace` (rejecting empty `Namespace` for `ServiceAccount` subjects and non-empty `Namespace` for `User`/`Group` subjects) and prevent username/prefix spoofing.
- **Admission response leakage:** Ensure denial/warning messages explain policy violations cleanly without leaking unrelated cluster secrets or internal topology.

### 3. Transport and TLS Security

- **TLS and CA injection:** Require HTTPS webhook endpoints with valid `caBundle` injection (for example, cert-manager `cert-manager.io/inject-ca-from` annotations) and confirm HTTP/2 hardening flags in `cmd/main.go` remain intact.
- **Network reachability:** Check whether webhook Service ports and NetworkPolicies (when configured) restrict ingress to the Kubernetes API server.

### 4. Mutating Webhook Safety

- **Injection abuse:** On mutating webhooks (such as `/mutate-pod-placement`), verify user-controlled Pod labels or annotations cannot trick the mutator into stripping security contexts, bypassing `EnforcementMode` (`Required`/`Forbidden`), or injecting arbitrary tolerations/node selectors outside the resolved policy.
- **Reinvocation and ordering:** Check whether `reinvocationPolicy` is appropriate when other mutating webhooks (such as sidecar injectors) run alongside this webhook, and verify mutations are idempotent if invoked more than once.
- **Parity across deploy surfaces:** Confirm `failurePolicy`, `timeoutSeconds`, `namespaceSelector`, `sideEffects`, and webhook paths match across Kustomize manifests (`config/webhook/`, `config/default/`), `dist/install.yaml`, and Helm templates (`dist/chart/templates/webhook/`).

## Output

Report findings ordered by severity (`BLOCKER` / `HIGH` / `MEDIUM` / `LOW`), each with `file:line`, the admission risk, a concrete bypass or outage scenario, and the recommended fix.
