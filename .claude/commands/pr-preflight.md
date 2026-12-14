---
description: Run pre-PR review passes (adversarial, docs-drift, and conditional K8s security passes) in parallel fresh subagents
argument-hint: [base-branch]
---

Run the pre-PR review passes over this branch against base: **$ARGUMENTS** (empty means `main`).

Follow `.agents/skills/review-preflight/SKILL.md`. Invoking this command authorizes spawning one read-only subagent per applicable pass concurrently in a single turn.

1. Fetch and resolve the base branch (`refs/review-base/<base-branch>`) per `review-preflight` §1; stop if fetch fails.
2. Run the mechanical gates (`make fmt vet test`, `make lint`, `helm lint ./dist/chart`) in the main context.
3. Determine applicable passes (`review-adversarial`, `review-docs-drift`, plus `review-security-k8s-rbac` and/or `review-security-k8s-admission` when matching paths changed) and spawn one read-only subagent per pass, withholding your plan, reasoning, and commit messages.
4. Report the merged severity-ordered disposition list, which passes ran or were skipped, and any uncovered gaps before editing code or updating the PR description.
