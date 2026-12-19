<p align="center">
  <a href="#tech-stack">
    <img src="https://skillicons.dev/icons?i=azure,python,fastapi,githubactions,kubernetes,prometheus,docker&amp;theme=light" alt="Technology stack: Azure, Python, FastAPI, JavaScript, HTML, CSS, and PowerShell" />
  </a>
</p>



<h1 align="center">Intelligent AKS</h1>

An Azure Kubernetes Service cluster for containerized web applications, run by **agents** that watch,
scale, heal and operate it. They act on their own for safe, reversible changes and ask a human for anything
major. Claude, through Microsoft Foundry, is an advisor for cases the rules don't cover. Its plans pass the
same guardrails as every other action.

- **Infrastructure:** Terraform (AzureRM), AKS with Azure CNI Overlay, ACR, Key Vault with the CSI driver,
  Azure Monitor and App Insights.
- **GitOps:** Flux v2 applies everything in-cluster from this repository.
- **Agents:** Python 3.12+:
  - **kopf** operators in the cluster: Pod Health, Scaling, Deployment;
  - **FastAPI** on Azure Container Apps: Node Pool, Security, Orchestrator.
- **Agent communication:** Kubernetes custom resources (`AgentEvent`), not message queues.
- **Humans in the loop:** Slack/Teams notifications, and approvals in an Entra-protected ops portal.
- **Observability:** Prometheus, Grafana, App Insights, Container Insights.

| Document | For |
| --- | --- |
| [docs/architecture.md](docs/architecture.md) | How the system is built: infrastructure, agents and their rules, guardrails, the LLM layer, security, CI/CD |
| [docs/operations.md](docs/operations.md) | Running it: access, approvals, controlling agents, logs and KQL, data, secrets, tests |

## What the agents do

| Agent | Runs | Handles |
| --- | --- | --- |
| **Pod Health** | AKS, every 30 s | Restarts pods in a crash loop, raises memory after OOMKills, routes Pending pods, cordons nodes under pressure |
| **Scaling** | AKS, every 60 s | Scales on CPU, request spikes, queue depth and memory; steers HPAs instead of replicas; calms flapping |
| **Deployment** | AKS, on each rollout | Rolls back rollouts that crash, stall, or regress error rate or latency, then blocks deploys until a human approves |
| **Node Pool** | Container Apps, every 5 min | Tunes autoscaler bounds, replaces NotReady nodes, proposes Kubernetes upgrades |
| **Security** | Container Apps, every 6 h | CVEs, privileged or root containers, RBAC drift from Git, TLS expiry (renews under 7 days), old secrets |
| **Orchestrator** | Container Apps, always on | Correlates escalations into incidents, applies cross-agent rules, asks Claude when no rule fits |

The **ops portal** (`ops.<zone>`) shows the agent timeline and pending approvals, and includes a read-only
chat with Claude.

Agents act immediately on non-destructive actions: pod restarts, scaling, resource adjustments and rollbacks.
These always need a human's approval:

- node pools beyond 15 nodes;
- cluster upgrades;
- network policy changes;
- PVC deletion;
- unblocking deploys.

## Repository layout

```text
azure.yaml              Azure Developer CLI: `azd up` / `azd down` (Terraform provider + hooks)
terraform/              root module, modules/{networking,acr,aks,monitoring,keyvault,dns},
                        main.tfvars.json + provider.conf.json (azd), environments/*.tfvars (templates),
                        agent-images.auto.tfvars.json (Container Apps image tags, CI-managed),
                        bootstrap/*.ps1 (state storage, azd hooks, image builds, secrets, CI identity)
k8s-base/               everything Flux applies: namespaces, rbac, ingress, cert-manager, monitoring,
                        crds (AgentEvent), web-apps (the store), flux-system (the Flux layers)
agents/
  shared-contracts/     event models, action catalog, guardrails (shared by all agents)
  in-cluster/shared/    framework: k8s client, Prometheus, ActionExecutor, loop, AgentEvents, notifications
  in-cluster/<agent>/   pod-health-agent, scaling-agent, deployment-agent, ops-portal
  out-of-cluster/<agent>/ node-pool-agent, security-agent, orchestrator-agent
  integration-tests/    end-to-end scenarios run as Jobs against the live cluster
dashboards/             Grafana dashboards (provisioned by Flux)
scripts/                store-load.py: synthetic shoppers to watch the agents scale
.github/workflows/      terraform, build-agents, deploy-agents, integration-tests
docs/                   architecture and operations
```

## Deploying

### Prerequisites

- An Azure subscription where you are **Owner** (Terraform creates role assignments), with quota for about
  20 vCPUs of `Standard_DSv5` in the region (the default node pools start at 5 nodes).
- In Microsoft Entra ID, permission to register applications and create security groups (allowed for
  members by default). Terraform registers the ops portal and Grafana sign-in apps.
- A **DNS name** you control for the public hostnames, for example `aks.example.com`. Terraform creates it as
  an Azure DNS zone. When its parent zone is an Azure DNS zone in the same subscription, the delegation is
  created automatically; otherwise you add four NS records at your DNS provider (the deployment prints them).
- Tools: [Azure Developer CLI](https://aka.ms/azd-install) (azd) 1.10+, Azure CLI 2.60+,
  [PowerShell 7](https://aka.ms/powershell), Terraform 1.11+, git.
- Optional: a Microsoft Foundry account with a Claude deployment (`claude-opus-5-5`) for the LLM layer, and a
  Slack or Teams incoming webhook for notifications.

Flux deploys the cluster from a Git repository, so **fork this repository** (it must stay public, or see
[private repositories](#private-repositories)) and deploy from your clone of the fork.

### Deploy with azd

```bash
az login                                # Terraform signs in through the Azure CLI
azd config set auth.useAzCliAuth true   # let azd use the same sign-in
azd env new aksdemo                     # the environment name also becomes the resource name prefix
azd env set DNS_ZONE_NAME aks.example.com
azd up                                  # asks for the subscription and region
```

`azd up` takes about 45 minutes the first time:

1. **preprovision** settles the settings in the azd environment (`.azure/<env>/.env`, git-ignored): your
   object ID (cluster admin and approver), your public IP (the only address allowed on `admin.<zone>`), the
   repository Flux syncs (your clone's `origin`). It creates the Terraform state storage account and the
   App Insights resource the web apps report to.
2. **provision** runs `terraform apply`: network, AKS, ACR, Key Vault, DNS, monitoring, the Entra apps, the
   Container Apps agents and Flux. On the first run, Terraform also generates the platform secrets in Key
   Vault and builds the Container Apps agents' images in ACR (ACR Tasks, no local Docker).
3. **postprovision** builds the in-cluster agents' images, stores the webhook URLs, waits for Flux to install
   ingress, cert-manager, monitoring, the store and the agents, and prints the URLs:
   `store.<zone>`, `ops.<zone>` (approvals), `grafana.<zone>` and `admin.<zone>`.

Optional settings, set with `azd env set NAME value` before `azd up` (or later, then `azd provision`):

| Setting | Default |
| --- | --- |
| `SLACK_WEBHOOK_URL` / `TEAMS_WEBHOOK_URL` | none (notifications off); stored in Key Vault, never in Git |
| `FOUNDRY_ACCOUNT`, `FOUNDRY_RESOURCE_GROUP`, `FOUNDRY_DEPLOYMENT` | none (LLM layer off); deployment `claude-opus-5-5` |
| `APPROVERS_GROUP_ID` | a new Entra group `<project>-<env>-approvers` with you in it |
| `ADMIN_ALLOWED_CIDRS` | your current public IP (`/32`), comma-separated list |
| `AKS_ADMIN_PRINCIPAL_IDS` | you; comma-separated object IDs of cluster admins |
| `AKS_PROJECT` / `AKS_ENVIRONMENT` | the azd environment name / `dev` (`staging` and `prod` use larger defaults) |
| `AKS_KUBERNETES_VERSION` | the region's default AKS version |
| `DNS_PARENT_ZONE_NAME`, `DNS_PARENT_ZONE_RESOURCE_GROUP` | detected when the parent zone is in the subscription |
| `GITOPS_REPO_URL` / `GITOPS_BRANCH` | your clone's `origin` as https / `main` |

The full list is at the top of [terraform/bootstrap/azd-preprovision.ps1](terraform/bootstrap/azd-preprovision.ps1).
The Claude deployment's account needs no key: the orchestrator calls it with its managed identity.

**If a step fails**, fix the cause and run `azd up` again: Terraform picks up where it stopped and the hooks
are idempotent. A region can refuse new AKS clusters or Container Apps environments when it is short of
capacity (`AKSCapacityHeavyUsage`, `ManagedEnvironmentCapacityHeavyUsageError`): run `azd down --force --purge`,
pick another region with `azd env set AZURE_LOCATION <region>` and run `azd up` again. You need about
20 vCPUs of `standardDSv5Family` quota in the region. A resource whose creation failed can stay behind in
`rg-<project>-<env>` without being in the Terraform state; `azd down` then stops with *the Resource Group
still contains Resources*: delete what it lists (`az resource delete --ids <id>`) and run `azd down` again.
Key Vault names are global and a deleted vault keeps its name until it is purged: if `azd down` did not
finish its purge, run `az keyvault purge -n kv-<project>-<env>-<suffix> --location <old region>` before
deploying to another region (`az keyvault list-deleted` shows the name).

**Remove everything** with `azd down`. The bootstrap resource group (`rg-<project>-shared`: state and App
Insights) stays for the next `azd up`; delete it with `az group delete -n rg-<project>-shared`.

**Costs:** five D-series VMs, a Container Apps environment, Log Analytics, Azure Monitor workspace, a public
IP and DNS: plan for roughly USD 25-35 a day in `dev`. `azd down` stops all of it.

### Without azd

The Terraform configuration works on its own:

```bash
./terraform/bootstrap/bootstrap-state.ps1 -Subscription <id> -Location swedencentral -Prefix <project>
cp terraform/environments/dev.tfvars terraform/environments/dev.local.tfvars   # git-ignored: fill it in
terraform -chdir=terraform init -backend-config="resource_group_name=rg-<project>-shared" \
  -backend-config="storage_account_name=<state account>" -backend-config="container_name=tfstate" \
  -backend-config="key=<project>-dev.tfstate"
terraform -chdir=terraform apply -var-file=environments/dev.local.tfvars
./terraform/bootstrap/build-images.ps1 -Registry <acr name> -InCluster
```

Terraform runs the two first-deployment scripts itself (`platform-secrets.ps1`, `build-images.ps1` for the
Container Apps images), so PowerShell 7 and a signed-in Azure CLI are needed wherever Terraform runs.

### Private repositories

Flux reads a public repository over HTTPS. For a private one, use `GITOPS_REPO_URL=ssh://git@github.com/<owner>/<repo>.git`
with a read-only deploy key: deploy once with `gitops = null` (or a public URL), run
`terraform/bootstrap/flux-deploy-key.ps1 -Repo <owner>/<repo> -KeyVault <key vault>`, then provision again.

### CI/CD (optional)

After the first deployment, GitHub Actions can take over: every merge to `main` builds and rolls out the
agents and applies Terraform. Set it up once:

1. Create the GitHub identity (OIDC, no stored credentials). It needs an Entra admin with the Privileged Role
   Administrator role once, for its Microsoft Graph permissions:

   ```powershell
   ./terraform/bootstrap/github-oidc.ps1 -Subscription <id> -Prefix <project> -Repository <owner>/<repo>
   ```

   It stores `AZURE_CLIENT_ID`, `AZURE_TENANT_ID` and `AZURE_SUBSCRIPTION_ID` as repository **secrets**
   (masked in logs, which are public on a public repository) and `ACR_NAME` as a variable.
2. Add two more repository secrets:
   - `TF_VARS`: the environment's tfvars (HCL), for example a filled-in copy of `terraform/environments/dev.tfvars`
     with the identity's principal ID in `ci_principal_ids`;
   - `TF_BACKEND_CONFIG`: the backend settings in HCL, one `name = "value"` per line: `resource_group_name`,
     `storage_account_name`, `container_name` (`"tfstate"`) and `key` (with azd: the `RS_*` values in
     `.azure/<env>/.env`).
3. Create the `dev` GitHub environment (add a required reviewer to gate applies).

Pull requests from forks run lint and tests only; they get no Azure access.

### Day-to-day changes

| Change | How |
| --- | --- |
| Infrastructure | Edit `terraform/`, open a PR, read the plan summary, merge (or `azd provision`) |
| Cluster configuration or apps | Edit `k8s-base/`, merge; Flux applies within 10 minutes |
| Agent code | Edit `agents/`, open a PR (lint, tests, image build), merge; CI builds, tags and rolls out |
| Verify end to end | Actions → **integration-tests** → Run workflow (about 20–25 minutes) |
| Watch the agents scale | `python scripts/store-load.py --url https://store.<zone> --rps 50 --ramp 120 --duration 1200` |

## Configuring agents for your app

Agents take their instructions from annotations on your Deployment, kept in Git with the app:

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: checkout
  namespace: web-apps
  annotations:
    agents.io/min-replicas: "3"          # floor agents enforce (default 2)
    agents.io/max-replicas: "12"         # ceiling; at the ceiling agents escalate (default 20)
    agents.io/scaling-strategy: "aggressive"   # conservative (default) | aggressive | off
    agents.io/auto-rollback: "true"      # Deployment Agent watches rollouts and rolls back regressions
    agents.io/appinsights-role: "checkout"     # App Insights cloud_RoleName for error/latency baselines
    agents.io/queue-metric: 'sum(rabbitmq_queue_messages{queue="orders"})'  # extra scaling signal
    agents.io/max-memory: "1Gi"          # cap for automatic memory increases (default 2Gi)
    agents.io/owner-channel: "#checkout" # team channel (recorded; routing not implemented yet)
    # agents.io/protected: "true"        # no destructive agent action at all
```

The pod template needs readiness and liveness probes and CPU/memory requests, because the agents measure
utilisation against requests. Once an agent changes replicas, resources or HPA bounds, Flux keeps the live
value. See [agent-owned fields](docs/operations.md#agent-owned-fields) for how to push a new value from Git.

## Adding a new agent

**In-cluster agent** (kopf, namespace `agents`):

1. Create `agents/in-cluster/<name>-agent/` with `Dockerfile`, `src/<name>_agent/`, `manifests/` and
   `tests/`. Copy `pod-health-agent`: the build context is `agents/`, and the image installs the
   `in-cluster` extra from `pyproject.toml`.
2. Write the three parts `AgentLoop` needs (`agents/in-cluster/shared/loop.py`):
   - `observe.py`: a collector that returns a snapshot;
   - `rules.py`: a **pure** rule engine, `snapshot -> [Decision]`, easy to unit-test;
   - `agent.py`: dispatch, mapping each decision to an `ActionExecutor` method. Never call the Kubernetes
     API directly to change something: the executor applies guardrails, records events and returns
     rollback info.
3. Wire `main.py` like the existing agents: `CrdEventSink`, `NotificationSink`, `E2EMarker`,
   `register_inbox` and `register_approvals`.
4. If the agent needs a new kind of action, add it to `ActionType` in `agents/shared-contracts/actions.py`.
   Classify it as destructive or approval-required, implement it in `ActionExecutor`, and add tests.
5. Manifests: ServiceAccount, ConfigMap (thresholds only, no secrets), SecretProviderClass (webhooks),
   Deployment (agent pool toleration, non-root), Service, ServiceMonitor and PDB. Bind the ServiceAccount to
   the least-privilege roles in `k8s-base/rbac/bindings.yaml`.
6. Add a Flux Kustomization in `k8s-base/flux-system/agents.yaml`. CI picks up any folder with a
   `Dockerfile` automatically. If the manifests use a new `${VAR}`, merge the Terraform change that
   provides it **first**; otherwise Flux substitutes an empty value.
7. Add unit tests (`pytest` from `agents/`), and an integration scenario under
   `agents/integration-tests/tests/` if the agent changes workloads.

**Out-of-cluster agent** (FastAPI on Container Apps):

- Follow `node-pool-agent`, using `agents/in-cluster/shared/remote.py` for the AKS client, Azure Monitor
  PromQL and the AgentEvent inbox.
- Add a user-assigned identity, its role assignments and a Container App in `terraform/main.tf`, an entry in
  `terraform/agent-images.auto.tfvars.json` (the variable's validation lists the required agents), and add the
  identity to `agent-infra` (or a narrower role) in `k8s-base/rbac`.

## Local development

```bash
cd agents
python -m venv .venv && .venv/Scripts/pip install -e ".[dev,in-cluster,out-of-cluster,portal]"   # bin/ on Linux/macOS
.venv/Scripts/ruff check . && .venv/Scripts/ruff format --check .
.venv/Scripts/python -m pytest
```

The unit tests mock Kubernetes, Prometheus, Azure and Claude, so they need no cloud access. The real checks
run in Azure: open a PR for CI, and run the integration-tests workflow against the live cluster.

## Contributing, security and license

- [CONTRIBUTING.md](CONTRIBUTING.md): how to propose changes, run the checks and add agents.
- [SECURITY.md](SECURITY.md): how to report a vulnerability privately.
- [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md): Contributor Covenant 2.1.
- [SUPPORT.md](SUPPORT.md): where to ask questions.
- Licensed under the [MIT License](LICENSE).
