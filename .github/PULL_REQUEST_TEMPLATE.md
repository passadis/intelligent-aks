## What and why

<!-- What does this change, and which issue does it address? -->

## How it was tested

- [ ] `ruff check` / `ruff format --check` and `pytest` (from `agents/`)
- [ ] `terraform fmt -check` and `terraform validate` (if `terraform/` changed)
- [ ] Deployed and checked in Azure (`azd up`, integration tests), if relevant: describe below

## Checklist

- [ ] Agent actions go through `ActionExecutor` (guardrails, events, rollback info); anything destructive needs approval
- [ ] Unit tests added or updated for the rules, guardrails or actions touched
- [ ] Docs updated (rule tables in `docs/architecture.md`, procedures in `docs/operations.md`)
- [ ] No values that identify a deployment (IDs, IPs, domains, webhook URLs) and no secrets
