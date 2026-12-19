# Contributing

Thanks for your interest in Intelligent AKS. Bug reports, fixes, new agent rules and documentation
improvements are all welcome.

## Before you start

- **Bugs and ideas:** open an issue with the matching template first, so we can agree on the approach before
  you invest time in a pull request.
- **Security problems:** never in a public issue. See [SECURITY.md](SECURITY.md).
- **Code of conduct:** everyone taking part follows the [Code of Conduct](CODE_OF_CONDUCT.md).

## Ground rules of the design

Changes are reviewed against the principles the project is built on:

1. Agents act on their own only for non-destructive, reversible actions; major changes need a human's approval.
2. Every agent action goes through `ActionExecutor`: guardrails first, then an event, a Kubernetes Event on the
   target and a result with rollback information. Agents never change the cluster through the Kubernetes API
   directly.
3. The LLM is an advisor, never an executor: its plans pass the same validation and guardrails.
4. No secrets in Git, ConfigMaps, environment variables or the Terraform state: Key Vault + CSI driver, managed
   identities, OIDC.
5. Infrastructure is Terraform; cluster configuration is Flux (GitOps); agents are Python 3.12+.

New dependencies need a short justification in the pull request.

## Development setup

```bash
cd agents
python -m venv .venv
.venv/Scripts/pip install -e ".[dev,in-cluster,out-of-cluster,portal]"   # .venv/bin/ on Linux/macOS
```

Run the same checks as CI before you push:

```bash
cd agents
.venv/Scripts/ruff check . && .venv/Scripts/ruff format --check .
.venv/Scripts/python -m pytest
terraform -chdir=../terraform fmt -check -recursive
terraform -chdir=../terraform init -backend=false && terraform -chdir=../terraform validate
```

The unit tests mock Kubernetes, Prometheus, Azure and Claude, so they need no cloud access. To try a change
end to end, deploy your fork with `azd up` (see the [README](README.md#deploying)) and run the
integration tests against it.

## Pull requests

- One topic per pull request; keep refactoring separate from behavior changes.
- Add or update unit tests for every rule, guardrail and action you touch. Agent rules are pure functions
  (`snapshot -> decisions`), so they are easy to test.
- Update the docs in the same pull request: the agent rule tables in [docs/architecture.md](docs/architecture.md),
  annotations and procedures in [docs/operations.md](docs/operations.md).
- Never commit values that identify a deployment (subscription or tenant IDs, object IDs, IP addresses, domains,
  webhook URLs). Use placeholders such as `<zone>`, `aks.example.com` and `203.0.113.10`.
- Pull requests from forks run lint, tests and image builds; they get no access to Azure.

How to add a new agent is described in the [README](README.md#adding-a-new-agent).

## License

By contributing, you agree that your contributions are licensed under the [MIT License](LICENSE).
