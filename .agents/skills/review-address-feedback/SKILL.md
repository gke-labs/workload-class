---
name: review-address-feedback
description: Addresses automated and human code review feedback on an open pull request — triages threads, applies verified fixes, replies with evidence, and resolves settled discussions cleanly.
---

# Task

Process a round of review feedback from human reviewers or automated reviewers (such as `gemini-code-assist[bot]`) on an open pull request until every thread has a verified disposition and CI is green.

## Workflow

1. **Collect full PR state against the current head:**
   - Read all unresolved review threads, review-body comments, and failing CI checks on the PR (`gh pr view` / GraphQL `reviewThreads` / `gh pr checks`).
   - Verify your local checkout is at the PR's current head commit before evaluating any finding.

2. **Cross-check `## Self-Review`:**
   - Confirm whether any raised issue was already recorded or reasoned about in the PR description's `## Self-Review` section; reuse verified arguments rather than contradicting earlier analysis.

3. **Triage every thread:**
   - **Fix:** Valid correctness, safety, security, test-gap, or convention defect in the diff.
   - **Refute with proof:** Factually wrong finding or already guarded elsewhere — cite the exact `file:line`, invariant, or test output.
   - **Defer / design question:** Larger architectural changes or out-of-scope follow-ups — explain why, file a tracking issue when warranted, and ask the human reviewer before building new abstractions during a review round.

4. **Fix the class and verify locally:**
   - Fix all sibling sites of the same bug class inside the touched scope and add a unit or envtest regression test that fails without the fix.
   - Run local verification before pushing:
     ```bash
     make fmt vet test
     make lint
     helm lint ./dist/chart
     ```
   - For non-trivial fixes, run `review-preflight` on the updated diff before pushing.

5. **Push cleanly in a single round:**
   - Avoid repeated micro-pushes that restart CI unnecessarily.
   - If the PR is already `APPROVED` and only needs to catch up with `main` (without merge conflicts), prefer GitHub's update-branch API over a local rebase/force-push so existing approvals are not unnecessarily dismissed.
   - Update the PR description's `## Self-Review` and `## Testing` sections to match the new head.

6. **Reply with verifiable evidence and resolve cleanly:**
   - Reply in every thread with either the fixing commit SHA, the source-grounded refutation (`file:line`), or the follow-up issue reference.
   - **Resolve** threads that are fixed by a commit, or automated-reviewer threads that are cleanly refuted/deferred with a clear reason (branch protection on repositories with required conversation resolution blocks merge until threads are resolved).
   - **Leave open** any unresolved design disagreement with a human reviewer so they can confirm and resolve it.
