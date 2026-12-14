---
name: review-preflight
description: Runs pre-PR review passes (adversarial, docs-drift, and conditional Kubernetes RBAC/admission security passes) in fresh contexts that did not write the change, then merges results into a single Self-Review disposition list.
---

# Task

Run every applicable pre-PR review pass in a fresh context that did not write the change, run local mechanical verification gates, and merge findings into a single severity-ordered disposition list for the pull request's `## Self-Review` section.

## 1. Fix the Diff Range

Always fetch the target base branch first so base drift does not pollute or hide changes:

```bash
BASE_BRANCH="${BASE_BRANCH:-main}"
BASE_REMOTE=$(git remote get-url upstream >/dev/null 2>&1 && echo upstream || echo origin)
git fetch "$BASE_REMOTE" "+refs/heads/$BASE_BRANCH:refs/review-base/$BASE_BRANCH" || exit 1
BASE="refs/review-base/$BASE_BRANCH"
git diff --stat "$BASE"...HEAD
```

Use three-dot (`"$BASE"...HEAD`) so comparison is anchored at the merge base. If `git fetch` fails, stop rather than reviewing against a stale local ref.

## 2. Select Applicable Passes

Inspect the changed file list (`git diff --name-only "$BASE"...HEAD`) and run:

- **`review-adversarial`** (`.agents/skills/review-adversarial/SKILL.md`, or `.gemini/styleguide.md` if absent) — **always**.
- **`review-docs-drift`** (`.agents/skills/review-docs-drift/SKILL.md`, when present) — **always**.
- **`review-security-k8s-rbac`** (`.agents/skills/review-security-k8s-rbac/SKILL.md`) — whenever the diff touches `config/rbac/`, `dist/chart/templates/rbac/`, `dist/install.yaml`, or `+kubebuilder:rbac` markers in `internal/`.
- **`review-security-k8s-admission`** (`.agents/skills/review-security-k8s-admission/SKILL.md`) — whenever the diff touches `internal/webhook/`, `cmd/main.go`, `config/webhook/`, `config/default/`, `dist/chart/templates/webhook/`, or `dist/install.yaml`.

Report explicitly which passes ran and which were skipped (and why).

## 3. Run Mechanical Gates First

Run the repository's deterministic checks in the main context and pass their output to the review passes:

```bash
make fmt vet test
make lint
helm lint ./dist/chart
```

If API types (`api/`) or Kubebuilder markers changed, also verify `make manifests generate` leaves no uncommitted drift and that Helm CRD template guards (`{{- if .Values.crd.enable }}`, `{{- if .Values.crd.keep }}`) remain intact under `dist/chart/templates/crd/`.

## 4. Spawn Fresh Contexts

Spawn one read-only subagent per applicable pass concurrently (or run each in a fresh session if subagents are unavailable). Do **not** run review passes in the authoring conversation: a context that just wrote the code rationalizes its own mistakes.

### What to Hand Each Pass

- Repository root path and the resolved diff range (`refs/review-base/<branch>...HEAD`)
- Path to the pass's `SKILL.md`
- Output summary from Step 3's mechanical gates
- Two mandatory constraints:
  > Derive the change's intent from the diff alone. Do not read the branch's commit message bodies, plan files, or scratch notes.
  > Report every finding, edit nothing, and leave the working tree untouched. Dispositions belong to the caller.

### What to Withhold

Withhold your implementation plan, reasoning, draft PR description, commit messages, and expected findings so the independent pass can surface gaps between stated intent and the actual diff.

## 5. Merge Findings and Act

1. **Deduplicate** overlapping findings across passes, keeping the version with the most concrete `file:line` and failure scenario.
2. **Verify conflicts directly in source** if two passes disagree.
3. **Act by confidence:**
   - **Confirmed defect:** Fix it (and any sibling sites of the same bug class), add a regression test, and record the fixing commit.
   - **Plausible / uncertain finding:** Do not blindly rewrite working code on a hunch; record it as an open question in `## Self-Review` with what would settle it.
   - **Deliberately not fixed:** State a concrete argument about this change (invariant, unreachable path, or linked follow-up issue).
4. **Re-run invalidated passes** in a fresh context after non-trivial fixes.

## Output

Produce a concise severity-ordered (`BLOCKER` / `HIGH` / `MEDIUM` / `LOW`) disposition list for the PR's `## Self-Review` section, stating:
- Which passes ran (and what each looked for, even when clean)
- Context type for each pass (subagent / fresh session)
- Any gaps not covered (for example, E2E Kind suite not run locally)
