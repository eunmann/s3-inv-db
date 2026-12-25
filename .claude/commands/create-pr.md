---
description: Push branch, create a pull request, and optionally request a Copilot review. Use when your work is committed and ready for PR.
allowed-tools: Bash(git push:*), Bash(gh pr create:*), Bash(gh pr edit:*), Bash(gh workflow run:*), Bash(gh run list:*), Bash(gh run view:*), Bash(gh run download:*), Bash(.claude/scripts/wait-copilot-review.sh:*), Bash(git log:*), Bash(git diff:*), Bash(git branch:*), Bash(git merge-base:*), Bash(gh pr list:*), Bash(gh pr view:*), Bash(git status:*), Bash(git add:*), Bash(git commit:*)
---

# Create Pull Request

Push the current branch, open a PR, and optionally request a Copilot review.

## Current State

- **Branch:** !`git branch --show-current`
- **Status:** !`git status --short`
- **Commits since main:** !`git log --oneline main..HEAD 2>/dev/null || echo "(on main — nothing to PR)"`

## Preflight Checks

Before creating anything, validate:

1. **Not on main.** If the current branch is `main`, stop and tell the user.
2. **No existing PR.** Run `gh pr list --head <branch> --state all --json number,state,url` to check for existing PRs:
   - If a **merged** PR exists for this branch, stop and tell the user the branch already has a merged PR.
   - If an **open** PR exists, stop and tell the user — offer to update it instead.
3. **Uncommitted changes.** If there are staged or unstaged changes, commit them first:
   - Review the diff to write the commit message in the `workflow` skill's Commit Messages format.
   - Stage and commit all relevant changes (exclude secrets, .env files).
4. **Critical path timed.** If the branch touches the index pipeline or the query path, dependencies included (bench/README.md "When to run"), it needs GitHub timings against `main`. If they are missing, open the PR as a draft (`--draft`) with "Timings pending" under Performance, and dispatch them after the push: `gh workflow run bench-scale.yml --ref <branch> -f suite=ingest|query -f base=main`. If they show a slowdown the user has not accepted, ask them now, as its own question with the numbers, what it buys and the alternative. No answer means no merge.
5. **Has commits ahead of main.** If `git log main..HEAD` is empty after handling uncommitted changes, stop and tell the user there is nothing to PR.

If a hard check fails (on main, existing PR, no commits), report the problem clearly and stop. Do not create a PR.

## Steps

If all preflight checks pass, execute all tool calls in a single message. After the tool calls, report the PR URL.

1. **Push** the branch: `git push -u origin $(git branch --show-current)`.

2. **Create the PR** using `gh pr create`. Analyze all commits since main (not just the latest) to write the title and body. The title uses the commit header format (`type(scope): summary`), because the squash merge makes it the commit on `main`. The body states what changed and why — neutral and factual, no commentary on effort or size. It always has a **Performance** section: for a critical-path change, the timing run and before → after per suite entry (CPU, wall time, peak memory, allocations, index size, with benchstat significance), and any slowdown the user accepted, with their answer; otherwise one line on why the change cannot alter code that runs there. Reporting a slowdown is not asking about it. Put each closed issue on its own `Closes #N` line — GitHub closes only the first issue of a comma-separated `Closes #a, #b` list:

```
gh pr create --title "<type(scope): summary, under 70 chars>" --body "$(cat <<'EOF'
## Summary
- <what changed and why, 1-3 bullets>

Closes #<issue>
Closes #<another issue>

## Performance
- <run URL>; <suite entry>: <before> → <after> (<metric>, p=<p>), or "No timings needed: <why it cannot alter critical-path code>."
- Accepted tradeoff: <slowdown, what it buys, the user's answer> (only if there is one)

## Test Plan
- [ ] <how to verify the changes>

🤖 Generated with [Claude Code](https://claude.com/claude-code)
EOF
)"
```

3. **Copilot review (optional)**: when the account has Copilot quota, run `.claude/scripts/wait-copilot-review.sh <pr>` in the background; when it reports, address the threads with `/address-pr-comments`. `/review-loop` is the required review.

4. **Report** the PR URL to the user.
