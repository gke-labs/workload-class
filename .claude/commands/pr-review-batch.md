---
description: Review one or more pull requests in parallel isolated worktrees, verify every claim against source, and save clean review reports
argument-hint: <pr-number> [pr-number ...]
---

Review these pull requests: **$ARGUMENTS**

Discover the repository dynamically via `gh repo view --json nameWithOwner -q .nameWithOwner` (never hardcode a remote name or clone path).

## Main Loop — Pre-flight and Fan-out

For each PR number, run one lightweight GraphQL check before spawning subagents:

```bash
REPO=$(gh repo view --json nameWithOwner -q .nameWithOwner)
gh pr view <N> --repo "$REPO" --json number,title,state,isDraft,headRefOid,baseRefName,author,reviewDecision,reviews,comments,body
```

- **Skip** drafts, closed, or merged PRs and report why.
- Check whether `gemini-code-assist` already reviewed `headRefOid` and whether the PR body includes a completed `## Self-Review` section. Summarize what is already covered and confirm with the user if any PR looks fully covered before spending a full review pass.
- Spawn **one subagent per remaining PR concurrently** in a single message. Do not review PRs directly in the main loop.

## Subagent Instructions (per PR)

1. **Create an isolated worktree** (never check out or merge PR branches in the primary checkout):
   ```bash
   MAIN_ROOT=$(dirname "$(git rev-parse --path-format=absolute --git-common-dir)")
   WT="$MAIN_ROOT/.claude/worktrees/pr-<N>"
   git -C "$MAIN_ROOT" worktree prune
   [ -d "$WT" ] || git -C "$MAIN_ROOT" worktree add --force -B "pr-<N>-review" "$WT" || exit 1
   cd "$WT" || exit 1
   ```
   If creating or entering the worktree fails, stop and report `status: skipped`.

2. **Fetch base and PR head, then test-merge:**
   ```bash
   REPO=$(gh repo view --json nameWithOwner -q .nameWithOwner)
   BASE_BRANCH=$(gh pr view <N> --repo "$REPO" --json baseRefName -q .baseRefName)
   BASE_REMOTE=$(git remote get-url upstream >/dev/null 2>&1 && echo upstream || echo origin)
   git fetch "$BASE_REMOTE" "$BASE_BRANCH"
   git fetch "$BASE_REMOTE" "refs/pull/<N>/head:pr<N>" --force
   git checkout -B "pr-<N>-review" "pr<N>"
   ```
   Attempt `git merge "$BASE_REMOTE/$BASE_BRANCH" --no-edit`. If it conflicts, record conflicting files, run `git merge --abort`, and review `"$BASE_REMOTE/$BASE_BRANCH"...pr<N>` (never invent conflict resolutions).

3. **Run review passes from `$MAIN_ROOT` (never from the PR worktree):**
   - Read `$MAIN_ROOT/.agents/skills/review-adversarial/SKILL.md` (or `$MAIN_ROOT/.gemini/styleguide.md` if absent).
   - If the diff touches RBAC markers/manifests, also apply `$MAIN_ROOT/.agents/skills/review-security-k8s-rbac/SKILL.md`.
   - If the diff touches admission webhooks/configs, also apply `$MAIN_ROOT/.agents/skills/review-security-k8s-admission/SKILL.md`.
   - Re-verify every candidate directly against source files (`CONFIRMED` / `PLAUSIBLE` / `REFUTED`), drop refuted items, and write the final review as a single confident first pass.
   - Check CI status via `gh pr checks <N> --repo "$REPO"` and existing threads so resolved items are not duplicated.

4. **Save report (do not post to GitHub):**
   Save to `$MAIN_ROOT/.claude/pr-reviews/pr-<N>.md` with header metadata (title, author, head SHA, base branch, conflicts), one-sentence intent, merge verdict, checks run, severity-ordered findings (`BLOCKER` / `HIGH` / `MEDIUM` / `LOW`), and non-findings for the record. Return a compact summary table row to the main loop.

## After Subagents Return

Print a single summary table (PR, title, verdict, finding counts by severity, report path) and list blockers concisely. Post comments to GitHub only if the user explicitly asks.
