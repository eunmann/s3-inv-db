# CLAUDE Workflow Guidelines

Follow this workflow for **every** change to this repo:

1. **Branching & Commits**
   - Always create a **feature branch** from `main` for any change.
   - Use **small, atomic commits** with clear, descriptive messages.
   - When the feature is complete and verified, **merge into `main`**, then **delete the merged feature branch** (local and remote).

2. **Linting**
   - Run the linter (e.g. `make lint`) **early and often**.
   - Let the linter **auto-fix** everything it can (e.g. `golangci-lint run --fix` if configured).
   - **Manually fix all remaining lint errors**. Do not ignore, silence, or disable linters without a strong reason.

3. **Testing**
   - For all new code, add **appropriate tests** (unit tests, integration tests, etc.).
   - Before declaring a feature branch “done”, run **all tests** (e.g. `make test` or equivalent) and ensure they pass.
   - Never merge code that introduces **failing or flaky tests**.

4. **Performance**
   - The project exists to load S3 Inventories quickly and to answer queries as fast as possible. **Never merge a change on the critical path (the entire index pipeline and the entire query path) without timings that show it is no slower, or the user's yes to the slowdown.** The packages, suites, command and full rule are in `bench/README.md` "When to run".
   - **Time it** against `main` for every shape it affects: no slowdown beyond noise in CPU, wall time, peak memory, allocations or index size. If no suite entry covers a shape, add one. Added checks and validation in per-row, per-prefix or per-query code count, and so do bumps of dependencies that run there.
   - **Only the user accepts a slowdown.** Ask before merging, as its own question, with the before and after numbers, what it buys and the alternative. A mention in a PR, commit or list is not asking. No answer means no merge.
   - **Skip timings only** when the change cannot alter code that runs on the critical path (comments, tests, log text, renames). When unsure, time it.
   - **Time on GitHub runners, never on the user's desktop** (`gh workflow run bench-scale.yml`), base and head interleaved. A failed or noisy run is no result.
   - Every PR has a **Performance** section: the run and its before → after numbers, plus any slowdown the user accepted; or one line saying why no timings were needed.

5. **Final Checklist Before Merge**
   - `make lint` passes with **zero** unaddressed issues.
   - `make test` (or equivalent) passes.
   - A critical-path change has **timings against `main`** from a GitHub run of the final code, with no slowdown the user has not accepted, and the PR's Performance section reports them (or says in one line why none were needed).
   - `/review-loop` has run on the branch, and PR Validation (its `Gate` job) is green on the final head.
   - The feature branch is merged cleanly into `main` (squash merge).
   - The merged **feature branch is deleted**.

Always follow this workflow consistently for all changes.

## North star

The project exists to load S3 Inventories quickly and to answer queries as fast as possible, with exact answers. Every change and every review is judged against:

1. **Exact answers.** Per-prefix object counts, bytes and per-tier stats equal what a direct scan of the inventory would give, for every supported format, key encoding and versioning mode. A build that cannot guarantee that fails loudly; it never reports success with missing data.
2. **Bounded builds.** Build memory stays within `GOMEMLIMIT` by the documented spill rules, and scratch disk within a documented multiple of the input. Nothing on the build path allocates per object or per prefix without a bound.
3. **Query cost independent of index size.** Lookups are O(1); listings are O(log n + the page shown), never O(all children) per page view.
4. **Never destroy what the user had.** A failed or cancelled build leaves no partial index and never deletes data it did not create; the server never evicts, unloads or overwrites an index out from under a reader.
5. **Never slower by accident.** No change slows a build or a query, or grows an index, unless the user accepted that tradeoff from measured numbers (section 4).

## Pre-release

The project is pre-release: no backwards compatibility, API versioning or index-format migrations. Change formats and APIs freely (bump the single format `Version`; old indexes are rebuilt) and note breaking changes in the PR.

## Working style

- **Never give time estimates.** No "this will take X hours/days/sessions," no "realistic for one session," no scoping language that anchors on duration. Quote the work, not the clock.
- **Never claim work is too big.** Do not propose stopping, deferring, or splitting because of perceived scope. Execute the task as given.
- **Do not short-circuit.** Do not stop mid-task list to ask for permission to continue, do not offer "checkpoint" off-ramps, do not summarize progress in lieu of doing the next item. When given a multi-task plan, run it to completion.

## Package structure

- **Domain-based, flat packages.** Name packages after the domain they own; keep the package tree shallow.
- **Split only on a clean need.** A package divides when the boundary is forced by an API contract, a circular import, a build constraint, or a clear domain seam. Size, line counts, or "lots of files" are not reasons to split. When in doubt, leave it.
