# Architecture

An AKS cluster runs containerized web applications. A set of agents watches the cluster, scales it, heals it
and operates it. Each agent applies fixed rules. Claude, through Microsoft Foundry, acts only as an advisor
for cases the rules don't cover. Every change goes through the same guardrails. Changes that are
destructive or large need a human to approve them.

This document covers the system's design. Day-to-day procedures are in [operations.md](operations.md), and
the quick start is in the [README](../README.md).

- [1. The big picture](#1-the-big-picture)
- [2. Azure infrastructure](#2-azure-infrastructure)
- [3. GitOps: what Flux applies](#3-gitops-what-flux-applies)
- [4. The agent framework](#4-the-agent-framework)
- [5. The agents](#5-the-agents)
- [6. Inter-agent communication: AgentEvent](#6-inter-agent-communication-agentevent)
- [7. Guardrails and approvals](#7-guardrails-and-approvals)
- [8. The LLM layer](#8-the-llm-layer)
- [9. Observability](#9-observability)
- [10. Security model](#10-security-model)
- [11. CI/CD](#11-cicd)
- [12. Integration tests](#12-integration-tests)
- [13. Agent-owned fields and Flux](#13-agent-owned-fields-and-flux)
- [14. Known limitations](#14-known-limitations)

---

## 1. The big picture

```mermaid
flowchart LR
  subgraph GH[GitHub]
    repo[(repo: main)]
    wf[GitHub Actions<br/>OIDC, no secrets]
  end

  subgraph AZ[Azure subscription]
    subgraph VNET[VNet]
      subgraph AKS[AKS cluster]
        flux[Flux v2]
        subgraph ns_web[web-apps]
          apps[AKS Store Demo<br/>+ DocumentDB, RabbitMQ]
        end
        subgraph ns_agents[agents]
          ph[Pod Health Agent]
          sc[Scaling Agent]
          dp[Deployment Agent]
          portal[Ops portal<br/>+ oauth2-proxy]
          ae[(AgentEvent CRs)]
        end
        subgraph ns_mon[monitoring]
          prom[Prometheus]
          graf[Grafana]
        end
        nginx[NGINX ingress<br/>+ cert-manager]
      end
      subgraph ACA[Container Apps env, internal]
        np[Node Pool Agent]
        sec[Security Agent]
        orch[Orchestrator Agent]
      end
    end
    kv[(Key Vault)]
    acr[(ACR)]
    appi[App Insights +<br/>Log Analytics]
    amw[Azure Monitor<br/>workspace]
    tbl[(Table Storage:<br/>incidents)]
    foundry[Microsoft Foundry<br/>Claude]
  end

  slack[Slack / Teams]
  human((Approver))

  wf -->|terraform apply| AZ
  wf -->|push images| acr
  wf -->|bump image tags| repo
  repo -->|pull| flux
  flux --> ns_web & ns_agents & ns_mon & nginx

  ph & sc & dp -->|PromQL| prom
  ph & sc & dp <-->|create / watch| ae
  np & sec & orch <-->|AKS API, Entra token| ae
  orch --> tbl
  orch -->|advisor only| foundry
  prom -->|remote write| amw
  np & orch -->|PromQL| amw
  ph & sc & dp & np & sec & orch -->|webhook| slack
  slack -->|Approve / Reject link| portal
  human --> portal
  portal -->|decision| ae
```

**How the agents behave:**

| Kind of action | Examples | What happens |
| --- | --- | --- |
| Non-destructive, reversible | restart a pod, scale a Deployment, adjust an HPA, raise a memory request, roll back a failed rollout | The agent acts at once, after the guardrails pass |
| Major or destructive | node pool beyond 15 nodes, cluster upgrade, network policy change, PVC deletion, unblocking deploys | An approval request goes to a human in Slack/Teams and the ops portal. With no answer, it is rejected after 1 hour. |
| Anything an agent can't handle | no rule matched, a rule hit its ceiling | An escalation, either to another agent (an AgentEvent) or to a human |

**Every action** goes through the shared `ActionExecutor`. It checks guardrails before doing anything and
publishes a `DecisionEvent`. It then records an `ActionEvent` (with rollback information), emits a
Kubernetes Event on the target object, and returns `{success, details, rollback_info}`.

## 2. Azure infrastructure

Everything is Terraform: `terraform/` holds the root module plus modules `networking`, `acr`, `aks`,
`monitoring`, `keyvault` and `dns`. `azd up` (`azure.yaml`) runs it with the deployment's settings from the
azd environment (`terraform/main.tfvars.json`); CI reads them from the `TF_VARS` repository secret.
`terraform/environments/` holds templates only: values that identify a deployment never go in Git. State
lives in an Azure Storage account and is accessed with Entra ID only (no shared keys).

| Area | What is deployed |
| --- | --- |
| Network | One VNet with four subnets: `aks-subnet`, `appgw-subnet`, `private-endpoints-subnet`, and an `aca-subnet` for the Container Apps environment. Each has a least-privilege NSG. |
| AKS | Azure CNI Overlay; system-assigned identity; OIDC issuer and workload identity; Azure Policy; Defender for Containers; Azure RBAC for Kubernetes with local accounts **disabled**. |
| Node pools | `system`: `Standard_D4s_v5`, 2–3 nodes, taint `CriticalAddonsOnly=true:NoSchedule`. `workload`: `Standard_D4s_v5`, 2–8 nodes, autoscaler. `agent`: `Standard_D2s_v5`, 1–3 nodes, label `role=agent`, taint `role=agent:NoSchedule`. |
| Registry | ACR, Standard SKU. The kubelet identity has AcrPull. |
| Secrets | Key Vault, used through the CSI Secrets Store driver. The kubelet identity has `Key Vault Secrets User`. |
| Monitoring | The existing App Insights (referenced, not created); Container Insights with ContainerLogV2; action groups; AKS diagnostic settings (API server, audit and controller-manager logs); an Azure Monitor workspace for Prometheus remote write. |
| DNS | A zone for the deployment, delegated from its parent (automatically when the parent is an Azure DNS zone in the subscription). Hosts: `store.`, `admin.`, `ops.`, `grafana.`. TLS comes from Let's Encrypt through cert-manager. |
| Out-of-cluster agents | An **internal** Container Apps environment in the VNet (private IP only, no public access), with a private DNS zone for its default domain. Each agent has its own user-assigned identity and Container App. |
| Agent state | A Storage account with an `incidents` table (orchestrator incident log) and an `llm-audit` blob container. |
| Identity glue | Entra apps for the ops portal and Grafana, with federated credentials (no client secrets). The approvers group is an existing one, or created with the operators as members. |
| LLM | The existing Foundry account is referenced, not created. The orchestrator and ops-portal identities have `Cognitive Services User` on it. |

Some resources are created outside the Terraform state, by idempotent PowerShell scripts in
`terraform/bootstrap/`:

| Script | Creates | Run by |
| --- | --- | --- |
| `bootstrap-state.ps1` | The state storage account and the "existing" App Insights | azd preprovision, before `terraform init` |
| `platform-secrets.ps1` | Grafana admin, store DB/MQ credentials, the oauth2-proxy cookie secret, a placeholder `slack-webhook-url`, and the Slack/Teams webhook URLs (read from environment variables, never from the command line). Values never enter the Terraform state. | Terraform on the first apply (`terraform_data.platform_secrets`); azd postprovision for webhooks |
| `build-images.ps1` | Agent images missing in ACR, built with ACR Tasks | Terraform (Container Apps images, before the apps); azd postprovision (in-cluster images) |
| `azd-preprovision.ps1`, `azd-postprovision.ps1`, `azd-postdown.ps1` | The azd environment settings; waiting for Flux; the summary | azd |
| `github-oidc.ps1` | The GitHub Actions managed identity, its federated credentials, and the repository secrets with its IDs. Graph permissions need a privileged Entra admin. | By hand, once, for CI |
| `flux-deploy-key.ps1` | A read-only GitHub deploy key for a **private** repository, whose private key is stored in Key Vault for Flux | By hand, private repositories only |

## 3. GitOps: what Flux applies

Terraform installs the AKS Flux extension and points it at `k8s-base/flux-system/`. That folder defines
one Flux `Kustomization` per layer, with `dependsOn` ordering. Terraform outputs (ACR login server, DNS zone,
Key Vault name, identity client IDs, Container Apps hostnames) reach the manifests through `postBuild`
substitution of `${VARS}`.

```mermaid
flowchart TD
  ns[namespaces] --> rbac & ingress & cm[cert-manager] & mon[monitoring] & web
  cm --> iss[cert-manager-issuers]
  ingress --> iss
  crds[crds: AgentEvent]
  mon --> smon[monitoring-servicemonitors] & dash[dashboards]
  iss --> web[web-apps]
  ingress --> web
  rbac & mon & crds --> agents["agent-pod-health / agent-scaling /<br/>agent-deployment / ops-portal"]
  rbac & crds --> it[integration-tests]
```

| Namespace | Contents |
| --- | --- |
| `web-apps` | The business workload: AKS Store Demo (store-front, store-admin, order-, product- and makeline-service, virtual-customer and virtual-worker load generators), DocumentDB and RabbitMQ, and the nightly `order-cleanup` CronJob (30-day retention) |
| `agents` | The three in-cluster agents, the ops portal, and all `AgentEvent` objects |
| `monitoring` | kube-prometheus-stack (Prometheus with 7-day retention and remote write to Azure Monitor, Grafana, Alertmanager) |
| `ingress` | NGINX ingress controller |
| `e2e` | The integration-test runner (Jobs, ServiceAccount, ConfigMap) |

## 4. The agent framework

All agents are Python 3.12+ and live under `agents/`, which is one Python project (`agents/pyproject.toml`).

| Package | Role |
| --- | --- |
| `shared-contracts/events.py` | Pydantic models: `ObservationEvent`, `DecisionEvent`, `ActionEvent`, `EscalationEvent`, and their mapping to `AgentEvent` objects |
| `shared-contracts/actions.py` | The `ActionType` catalog (shown below) and its classification: destructive, approval required |
| `shared-contracts/guardrails.py` | `min_replicas`, `max_replicas`, `is_protected`, `cooldown_check`, `requires_approval`, `blast_radius_check`, plus the annotation constants |
| `in-cluster/shared/k8s_client.py` | Wrapper around kubernetes-client with retry and exponential backoff |
| `in-cluster/shared/metrics.py` | Prometheus HTTP API helpers (CPU, memory, restarts, request and error rate, node allocatable vs requested) |
| `in-cluster/shared/actions.py` | `ActionExecutor`: every action, each one guarded, logged, emitted as a Kubernetes Event, and returned with rollback info. Also event sinks and the E2E marker. |
| `in-cluster/shared/loop.py` | `AgentLoop`: observe → decide → act, de-duplication, cooldowns, and the escalation path |
| `in-cluster/shared/agent_events.py` | `AgentEvent` create, watch and TTL; approval handling; the 1-hour auto-reject |
| `in-cluster/shared/notifications.py` | Slack/Teams webhooks with Approve and Reject links |
| `in-cluster/shared/remote.py` | What out-of-cluster agents need: an AKS client with Entra tokens, PromQL to Azure Monitor, and AgentEvent polling |

**Action catalog:** `restart_pod`, `scale_deployment`, `adjust_hpa`, `patch_resources`, `rollback_deployment`,
`cordon_node`, `uncordon_node`, `drain_node`, `cleanup_node`, `create_event`, `renew_certificate`,
`block_deployments`, `unblock_deployments`, `scale_node_pool`, `upgrade_cluster`, `change_network_policy`,
`delete_pvc`, `notify`, `escalate`.

**The loop.** Each agent supplies three things: a collector (`collect() -> snapshot`), a pure rule engine
(`evaluate(snapshot) -> [Decision]`) and a dispatcher. `AgentLoop` does the rest:

- Decisions still in cooldown are skipped quietly.
- An action blocked by a guardrail, or one that needs approval, becomes an escalation to a human.
- A failed action becomes an escalation to the orchestrator.
- Repeated observations and escalations are de-duplicated, so a lasting problem doesn't fire every loop.
- Requests from other agents arrive through the inbox. They run through the same guardrails as the agent's
  own decisions.

**Runtime.**

- In-cluster agents run under `kopf` in standalone mode, in the `agents` namespace, scheduled on the agent
  pool with toleration `role=agent`. Each has 1 replica and a PDB with `minAvailable: 1`. kopf's liveness
  probe checks that the last loop succeeded.
- Out-of-cluster agents are FastAPI apps on Container Apps. Each serves `/healthz`, `/status` and
  `/metrics`; the orchestrator also serves `/incidents` and `/llm`.
- Every agent exposes Prometheus metrics, and Prometheus scrapes them through ServiceMonitors (including
  the Container Apps, over the VNet).
- Setting `AGENT_DRY_RUN: "true"` in an agent's ConfigMap makes it decide and log without changing
  anything.

## 5. The agents

### Pod Health Agent (in-cluster, every 30 s)

It watches pods in `web-apps` through Prometheus and the Kubernetes API.

| Rule | When | Action |
| --- | --- | --- |
| crashloop-restart | CrashLoopBackOff, more than 5 restarts, same error | `restart_pod` |
| crashloop-escalate | CrashLoopBackOff, more than 10 restarts | Escalate to a human (approval) |
| crashloop-restart-budget | The workload was already restarted N times this hour | Escalate to a human (approval) |
| crashloop-varied-errors | More than 5 restarts, but the errors differ | Escalate to the orchestrator |
| oom-increase-memory | OOMKilled, below the memory cap | `patch_resources`: memory request and limit +25% |
| oom-at-max | OOMKilled, already at `agents.io/max-memory` (default 2Gi) | Escalate to a human (approval) |
| pending-insufficient-resources | Pending more than 2 min for lack of resources | Scaling request to the Scaling Agent |
| pending-no-fit | Pending more than 5 min, no node fits | Escalate to the Node Pool Agent |
| node-memory-pressure | Node has MemoryPressure | `cordon_node` and alert |
| node-disk-pressure | Node has DiskPressure | `cordon_node` and `cleanup_node` |
| node-pid-pressure | Node has PIDPressure | Alert |

### Scaling Agent (in-cluster, every 60 s)

If a Deployment has an HPA, the agent moves the HPA's `minReplicas`/`maxReplicas` and never sets replicas
directly.

| Rule | When | Action |
| --- | --- | --- |
| enforce-min-replicas | Replicas or HPA min below `agents.io/min-replicas` | Scale up to the floor |
| cpu-high-scale-up | CPU above 75% of requests for 5 min, below max | Add `ceil(current × 0.3)` replicas |
| cpu-high-at-max | The same, but already at max | Escalate to the orchestrator |
| request-spike-preemptive | Request rate above 3× baseline | Scale up ahead of the load |
| cpu-low-scale-down | CPU below 25% for 15 min, above min | Remove 1 replica |
| hpa-flapping-stabilize | More than 4 HPA scale events in 10 min | Set HPA min to the current replicas, then cool down |
| hpa-relax | An HPA min the agent raised is 30 min old and CPU is fine | Lower HPA min by 1, down to the floor |
| capacity-request | The scale-up needs more pods than the nodes can fit | Request to the Node Pool Agent |
| memory-high-increase-request | Working set above 85% of the memory request | Raise the request by 15%, up to the cap |
| memory-high-at-max | The same, but already at the cap | Escalate to a human (approval) |

The thresholds above are for `conservative`, the default. `agents.io/scaling-strategy: aggressive` uses
65% CPU, a step of `ceil(current × 0.5)`, a 2× spike factor and a 30-minute scale-down window. `off`
means the agent observes only.

### Deployment Agent (in-cluster, event-driven)

The agent tracks Deployments annotated `agents.io/auto-rollback: "true"` in `web-apps`. For each new rollout
it watches for 5 minutes, and the first matching rule rolls back (no approval):

1. More than 50% of the new ReplicaSet's pods are in CrashLoopBackOff.
2. The rollout makes no progress for 3 minutes, or hits `ProgressDeadlineExceeded`.
3. The error rate is 50% or more above the pre-deploy baseline.
4. p99 latency is 100% or more above the baseline.

**Where the telemetry comes from.**

- An app that reports to App Insights opts in with `agents.io/appinsights-role: <cloud_RoleName>`.
- Otherwise the agent uses the NGINX ingress metrics of the app's Service.
- Internal services with neither get only rules 1 and 2.

**After a rollback**, the agent blocks deploys of that Deployment:

- It sets `agents.io/deploys-blocked` and `kustomize.toolkit.fluxcd.io/reconcile: disabled`, so Flux stops
  applying Git to it.
- It notifies humans and raises an `unblock_deployments` approval request.
- Once a human approves, the agent removes both annotations.

### Node Pool Agent (Container Apps, every 5 min)

It calls Azure Resource Manager with its managed identity to change autoscaler settings, and the AKS API to
cordon and drain nodes.

| Rule | When | Action |
| --- | --- | --- |
| high-utilization | Pool requests above 80% of allocatable for 10 min, pool at or near its max | Autoscaler max +2 |
| unschedulable-at-max | Pods unschedulable, the pool that would fit them is at max | Max +2, then notify |
| low-utilization | CPU and memory below 30% for 30 min, nodes above min | Max −2, never below the baseline (`POOL_BASELINE_MAX`) or the current node count |
| node-notready | A node NotReady for more than 5 min | Cordon and drain; the autoscaler replaces it |
| kubernetes-n-minus-2 | Cluster version is N−2 or older | Upgrade to the next minor (approval) |
| (guardrail) | A new max above 15 nodes | Approval required |

### Security Agent (Container Apps, every 6 h)

| Finding | Response |
| --- | --- |
| Critical CVE in a running image (Defender for Containers, then Trivy) | Notify at once; approval |
| Privileged container | Alert; approval |
| RBAC drift: live (Cluster)Roles and Bindings vs Flux's inventory of Git | Alert with a diff; approval |
| Ingress TLS certificate expiring in under 14 days | Alert |
| Ingress TLS certificate expiring in under 7 days | `renew_certificate` through cert-manager, no approval |
| Container running as root | Alert |
| Key Vault secret older than 90 days | Alert (reads metadata only, never values) |

For this agent, "approval" means **acknowledgement**. The agent never changes workloads, images or RBAC.
Findings are de-duplicated by fingerprint, so the same finding isn't raised again every 6 hours.

### Orchestrator Agent (Container Apps, always on)

It receives every escalation and correlates them. It keeps an incident log in Azure Table Storage with these
columns: `incident_id`, timestamp, `source_agent`, `severity`, `description`, `actions_taken`, `status`,
`resolution_notes`.

| Rule | When | Action |
| --- | --- | --- |
| node-hotspot | Three or more agents report issues on one node within the correlation window | Cordon the node, subject to the blast-radius guardrail |
| capacity-first | The Scaling Agent and the Pod Health Agent both escalate about one workload | One capacity incident; asks the Scaling Agent to scale up, and the Node Pool Agent if nodes are full |
| bad-deploy | A rollback happened and traffic was not above baseline | Treated as a bad deploy, not capacity: capacity escalations for the workload are rejected for 1 hour and a human is told |
| (none matched) | — | The LLM layer (section 8), otherwise a human |

### Ops portal (in-cluster, `ops.<zone>`)

The ops portal isn't an agent. It is the human side of the system: a FastAPI app behind an oauth2-proxy
sidecar, where only members of the approvers Entra group can sign in. It provides:

- the pending approvals with Approve and Reject buttons (the Slack and Teams buttons open it);
- an agent timeline with filters, and an E2E badge on test events;
- each event's payload;
- links to Grafana;
- a chat with Claude that has read-only tools. Anything Claude suggests there becomes an approval
  request; it never runs directly.

## 6. Inter-agent communication: AgentEvent

Agents talk through a custom resource, not a message queue:
`agentevents.agents.io/v1alpha1` (`k8s-base/crds/agentevent.yaml`), stored in namespace `agents`.

- Every action and escalation becomes an `AgentEvent`. The spec holds the event payload; the labels hold
  `agents.io/event-type`, `source-agent`, `target-agent`, `severity`, `requires-approval` and, for test
  traffic, `e2e`.
- **In-cluster agents** watch `AgentEvent`s labelled `agents.io/target-agent=<self>` with a kopf handler.
  kopf records what it has handled, so a restart doesn't process an event twice.
- **Out-of-cluster agents** poll the same objects through the AKS API with an Entra token
  (`remote.AgentEventPoller`).
- The receiving agent writes the outcome to `status.phase`: `Pending` (not handled yet), `Resolved`,
  `Forwarded` (handed on as a new AgentEvent), `Rejected` (not acted on: blocked, not applicable, rejected
  or timed out) or `Failed`. An approval request becomes `Approved` or `Rejected`.
- **Approvals:** an escalation to `human` with `requires_approval` is an approval request. The ops portal
  writes the decision (`Approved`/`Rejected` plus `approvedBy`). The requesting agent then runs the attached
  `proposed_action`, and every guardrail except the approval requirement still applies. The requesting
  agent's janitor rejects requests that nobody answers within **1 hour**.
- Each agent deletes its own AgentEvents after 72 hours (`AGENT_EVENT_TTL_HOURS`).

`kubectl -n agents get agentevents` lists type, source, target, severity, resource, phase and summary.

## 7. Guardrails and approvals

`ActionExecutor` evaluates these before **any** action, whether the action comes from a rule, another agent,
an approval or Claude:

| Guardrail | Default | Override |
| --- | --- | --- |
| Protected resource: no destructive action | off | `agents.io/protected: "true"` |
| Replica floor / ceiling | 2 / 20 | `agents.io/min-replicas`, `agents.io/max-replicas` |
| Memory cap for automatic increases | 2Gi | `agents.io/max-memory` |
| One action may at most double a request | ×2 | — |
| Cooldown per resource and action type | per agent | Persisted as annotation `agents.io/last-action.<action>`, so it survives restarts |
| Blast radius | Keep at least 2 schedulable nodes; at most half the nodes cordoned | — |
| Node pool size | Above 15 nodes needs approval | — |
| Always needs approval | `upgrade_cluster`, `change_network_policy`, `delete_pvc`, `unblock_deployments`, and anything novel from the LLM | — |

## 8. The LLM layer

The **Orchestrator Agent** is the only agent that calls an LLM; the ops portal chat is the only other
caller. Both use the official **Anthropic Python SDK** (`anthropic`) with its `AnthropicFoundry` client,
calling the Foundry deployment `claude-opus-5-5`. They authenticate with their managed identity through
`azure-identity`, so there is **no API key**.

Claude is consulted only in four cases:

| Purpose | Trigger | Can act? |
| --- | --- | --- |
| `escalation` | An escalation to the orchestrator that no correlation rule handled | Yes, through guardrails |
| `correlation` | An open incident with signals from 2 or more agents where no rule fired | Yes, through guardrails |
| `anomaly` | Every 4 hours, on 24 hours of metrics | No: report only |
| `review` | After an incident is resolved: root cause analysis, stored on the incident | No |

**The context for each call:**

- a fixed system prompt (Kubernetes expert, conservative, never delete PVCs or stateful data);
- the action catalog and the current guardrails, sent as a cached system block;
- the cluster state: nodes, pod statuses, and Warning events from the last 30 minutes;
- the escalation or incident;
- the agents' actions from the last 2 hours.

The reply is a JSON `ActionPlan`, validated with `messages.parse`.

**What happens to a plan:**

1. It is checked statically. Unknown actions are rejected, and `delete_pvc` always is.
2. It is checked against the guardrails on the live objects, as a dry run.
3. The plan runs automatically only if every action is non-destructive and within guardrails, confidence is
   at least the threshold, and Claude did not ask for a human. Otherwise the **whole plan** goes to a human
   as an approval request, with Claude's reasoning.
4. If there is no answer (timeout, refusal, error or rate limit), the escalation goes to a human, just as it
   would without an LLM.

**Limits:**

- at most 10 calls per hour, with some calls reserved for incidents;
- a 30-second timeout with no retries;
- token usage and cost are tracked per call, with an alert once a day if spend passes $10;
- every prompt, response and outcome is written to the `llm-audit` blob container.

`GET /llm` on the orchestrator shows whether the layer is enabled, the calls made in the last hour and
today's spend.

## 9. Observability

| Signal | Where |
| --- | --- |
| App telemetry (existing) | App Insights; the Deployment Agent queries it for error rate and latency baselines |
| Container logs, Kubernetes events, node and pod inventory | Container Insights: the Log Analytics tables `ContainerLogV2`, `KubeEvents` and `KubePodInventory` |
| Cluster and agent metrics | Prometheus (7 days), remote-written to the Azure Monitor workspace for long-term storage |
| Agent actions | `AgentEvent`s, the Kubernetes Events on targets, agent logs, and the orchestrator incident table |
| Dashboards | Grafana at `grafana.<zone>`, provisioned from `dashboards/`: **Cluster overview**, **Agent activity**, **Remediation log** (incidents, MTTD, MTTR, escalation rate) |

Grafana uses Entra ID sign-in: members of the approvers group are Grafana Admins, and everyone else in the
tenant is a Viewer. A local admin account, whose credentials are in Key Vault, remains as break-glass
access.

## 10. Security model

- **No secrets in Git, ConfigMaps or environment variables.** Secrets live in Key Vault and are mounted as
  files through the CSI Secrets Store driver. Webhook URLs are read from those files on every send, so a
  rotated secret is picked up without a restart.
- **No stored credentials for Azure:**
  - GitHub Actions uses OIDC.
  - The in-cluster agents, the ops portal and Grafana use workload identity.
  - The Container Apps use user-assigned managed identities.
  - Flux pulls the public repository over HTTPS without credentials (a private fork uses a read-only deploy
    key kept in Key Vault).
- **Least privilege in Kubernetes:**
  - `agent-reader` (read pods, deployments, events, nodes, metrics) and `agent-writer` (patch Deployments
    and HPAs, create events, delete pods, namespaced to `web-apps`) for the in-cluster agents.
  - `agent-infra` for the out-of-cluster agents, bound to their Entra object IDs.
  - A dedicated role for the portal.
  - The CI identity is **not** a cluster admin. Its only Kubernetes rights are a custom Azure role scoped
    to namespace `e2e`.
- **Network:**
  - The Container Apps environment is internal: no public IP, reached only from the VNet.
  - The NSG on its subnet allows port 443 and the environment's edge-proxy port 31443 from the cluster.
  - `admin.<zone>` (store admin) accepts only allow-listed source IPs.
  - Pod Security Admission: `e2e` enforces the `restricted` profile, and every agent runs as non-root with
    a read-only root filesystem.

## 11. CI/CD

```mermaid
flowchart LR
  pr[Pull request] --> lint[build-agents: ruff, pytest,<br/>image builds without push]
  pr --> plan[terraform: fmt, validate,<br/>plan as a PR comment]
  merge[Merge to main] --> apply[terraform: plan + apply<br/>env 'dev']
  merge --> build[build-agents: build + push<br/>:sha and :latest]
  build --> deploy[deploy-agents]
  deploy -->|commit new tags| git[(main)]
  git -->|in-cluster agents| flux[Flux applies]
  deploy -->|dispatch| apply2[terraform apply:<br/>Container Apps images]
  manual[Manual dispatch] --> it[integration-tests]
```

- **`terraform.yml`:**
  - On a PR, it posts the plan as a PR comment.
  - On a push to main, it applies the saved plan through the GitHub environment `dev`.
  - There are no required reviewers: the repository's plan doesn't offer them for private repos, so the
    plan reviewed on the PR is the gate.
- **`build-agents.yml`:**
  - It runs lint and tests, and builds only the images a change touches. A change to the shared framework
    rebuilds every image.
  - On main, it pushes `<sha>` and `latest` tags to ACR.
- **`deploy-agents.yml`:**
  - It writes the new tags into Git. In-cluster agents get them in their `kustomization.yaml`
    (`images[].newTag`), which Flux applies.
  - Container Apps agents get them in `terraform/agent-images.auto.tfvars.json`. The workflow then dispatches
    `terraform.yml`, because commits made with `GITHUB_TOKEN` don't trigger workflows.
  - It never deploys the `integration-tests` image.
- **`integration-tests.yml`:** a manual run of the end-to-end scenarios (section 12).

## 12. Integration tests

`agents/integration-tests/` is one image that does two jobs: it runs pytest, and it plays the test workloads
(a web server, a crashing container, a memory hog and a load generator). `run.sh` starts one Job per
scenario in namespace `e2e`. The Jobs create workloads named `e2e-<scenario>-<run>` in `web-apps`, where the
agents watch, and assert on what the agents do.

| Scenario | Expected agent behaviour |
| --- | --- |
| platform | The agents are healthy, the LLM layer is enabled, AgentEvents are readable |
| kill_pods | Deleted pods are replaced with no escalation; replicas below the floor are scaled back up; a crash-looping pod is restarted |
| oom | Memory request and limit are raised; at the cap, a human escalation with approval |
| broken_image | Rollback of an image that can't be pulled and of a crashing release; deploys blocked; an unblock request raised |
| overload | Scale-up to max; escalation to the orchestrator, which handles it |

Test workloads carry the annotation `agents.io/e2e: "true"`. The agents respond for real, but every event
about a test workload is labelled `agents.io/e2e=true`, its notification starts with `[E2E]`, and the portal
shows an E2E badge. A full run takes about 20–25 minutes.

## 13. Agent-owned fields and Flux

Flux keeps the cluster equal to Git, but agents change some fields on purpose. The `web-apps` Flux
Kustomization uses `spec.ignore` so that Flux **keeps the live value** of these fields:

| Field | Owner | Excluded |
| --- | --- | --- |
| `Deployment /spec/replicas` | Scaling Agent | Workloads with `agents.io/protected: "true"` or `scaling-strategy: off` |
| `Deployment /spec/template/spec/containers/0/resources` | Pod Health Agent (OOM) and Scaling Agent (memory) | Protected workloads |
| `HorizontalPodAutoscaler /spec/minReplicas`, `/spec/maxReplicas` | Scaling Agent | — |

Git provides the initial values. After an agent changes one of these fields, a change to the same field in
Git is **not** applied. [operations.md](operations.md#agent-owned-fields) explains how to push a value from
Git anyway.

A rollback by the Deployment Agent also turns Flux off for that one Deployment until the unblock request is
approved (`kustomize.toolkit.fluxcd.io/reconcile: disabled`).

## 14. Known limitations

- **`agents.io/owner-channel` is not routed.** All notifications go to the platform's single Slack/Teams
  webhook. The orchestrator copies the owner channel into bad-deploy notifications, but nothing posts to
  that channel.
- **Only `dev` has been deployed.** The `staging` and `prod` templates (larger SKUs and quotas) have never been applied.
- **No GitHub required reviewers** on the `dev` environment: see section 11.
- **Terraform vs. the Node Pool Agent.** The agent tunes the workload pool's autoscaler `max_count` through
  ARM, so Terraform ignores `node_count` and `max_count` on that pool (`lifecycle.ignore_changes`). Changing
  `workload_pool.max_count` in tfvars therefore does **not** change an existing pool. Change the live value
  with `az aks nodepool update`, and update the agent's baseline (`POOL_BASELINE_MAX`, default
  `workload=8`), which is the floor it never scales the max below.
- **Kubernetes version drift.** If an approved upgrade by the Node Pool Agent moves the cluster to a newer
  minor version, `kubernetes_version` in tfvars no longer matches the cluster. Update it in the same week,
  or the next plan proposes a change Azure won't make (a downgrade).
- **The LLM layer depends on Foundry quota.** When Claude can't answer, the system falls back to the rules
  and to humans.
