# How we work with Git on this project

The same flow product companies use, and the same flow you need at work for Dev → SIT → Pre-prod → Prod.

## 1. Trunk-based development

- `main` is the only long-lived branch. It must always be deployable.
- Every change gets its own short branch, named by type:
  - `feature/...` new capability
  - `fix/...` bug fix
  - `ci/...` pipeline or deployment change
  - `docs/...` documentation only
- Branches live for hours or days, not weeks. Small PRs get reviewed fast and break less.

**Why not one branch per environment (dev/sit/prod branches)?** Because the same code then exists in four copies that drift apart, and "merging dev into sit" turns into a conflict festival. Here **code is built once and promoted**: the exact commit that passed dev goes to SIT, then pre-prod, then prod.

## 2. A day in the life of a change

```bash
git switch main
git pull
git switch -c feature/gold-star-schema      # 1. branch from latest main
# ... edit files ...
pytest -q                                   # 2. test locally first
git add notebooks/05_gold.sql
git commit -m "feat(gold): add star schema and business tables"   # 3. small, clear commits
git push -u origin feature/gold-star-schema # 4. push the branch
# 5. open a PR on GitHub → CI runs → reviewer comments → you fix → approve → merge
```

## 3. Commit messages (Conventional Commits)

`type(scope): what changed, in the imperative`

```
feat(silver): add SCD2 merge for product history
fix(bronze): retry stream once after schema change
ci: run bundle validate for all environments
docs(course): add level 2 checkpoint questions
```

## 4. What a good PR description has

1. **What** changed (one or two lines)
2. **Why** (the problem it solves)
3. **How it was tested** (unit tests, ran in dev, row counts)
4. **Risk / rollback** (what could break, how to undo)

## 5. Reviewer checklist (use this when you review my PRs)

- [ ] Do I understand every line? If not, comment and ask.
- [ ] Is it idempotent? What happens if this runs twice?
- [ ] What happens with late, duplicate or null data?
- [ ] Are table names, columns and comments clear?
- [ ] Is there a test, or a reason why not?
- [ ] Any secrets, hard-coded paths or environment names in the code?

## 6. Guardrails to switch on in GitHub (one-time setup)

**Settings → Branches → Add branch ruleset for `main`:**
- Require a pull request before merging
- Require status checks to pass → select `test`
- Block force pushes

**Settings → Environments → create `dev`, `sit`, `preprod`, `prod`:**
- `sit`, `preprod`, `prod`: tick **Required reviewers** → add yourself
- Then every deploy pauses with a "Review deployments" button. That button is your approval gate.

**Settings → Secrets and variables → Actions → New repository secret:**
- `DATABRICKS_HOST` = your workspace URL (e.g. `https://dbc-xxxx.cloud.databricks.com`)
- `DATABRICKS_TOKEN` = Databricks → Settings → Developer → Access tokens → Generate

> On a solo repo GitHub won't let you approve your own PR, so the ruleset requires the PR and green checks, not an approval count. In a team you'd add "Require 1 approval" and a CODEOWNERS file.

## 7. Undoing things safely

| Situation | Command |
|---|---|
| Undo a merged PR on `main` | `git revert <merge-commit> -m 1` → PR → merge (never rewrite main's history) |
| Your branch is behind main | `git pull --rebase origin main` |
| Wrong last commit message (not pushed yet) | `git commit --amend` |
| Throw away local changes to a file | `git restore <file>` |
