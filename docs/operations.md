# Operations manual

Day-to-day procedures for the platform team. For how the system is designed, see
[architecture.md](architecture.md).

Commands assume project `smartaks` in the dev environment: resource group `rg-smartaks-dev`, cluster
`aks-smartaks-dev` (with azd: `rg-<project>-<env>`, `aks-<project>-<env>`). Hostnames use `<zone>` for the
deployment's DNS zone (`DNS_ZONE_NAME`).

- [Access](#access)
- [Daily checks](#daily-checks)
- [Approvals](#approvals)
- [Controlling agents](#controlling-agents)
- [Agent-owned fields](#agent-owned-fields)
- [Deploy blocks after a rollback](#deploy-blocks-after-a-rollback)
- [Logs and queries](#logs-and-queries)
- [Store data: DocumentDB and RabbitMQ](#store-data-documentdb-and-rabbitmq)
- [Stopping and starting the store's data flow](#stopping-and-starting-the-stores-data-flow)
- [The LLM layer](#the-llm-layer)
- [Secrets](#secrets)
- [Integration tests](#integration-tests)
- [Changing infrastructure](#changing-infrastructure)

---

## Access

| What | Where | Who |
| --- | --- | --- |
| Ops portal (approvals, agent timeline, chat with Claude) | `https://ops.<zone>` | Members of the approvers Entra group |
| Grafana | `https://grafana.<zone>` | Approvers group as Admin, the rest of the tenant as Viewer. The local admin in Key Vault (`grafana-admin-user`/`-password`) is break-glass only. |
| Store / store admin | `https://store.<zone>` / `https://admin.<zone>` | Public / allow-listed IPs (`admin_allowed_cidrs`) |
| Cluster API | Azure RBAC for Kubernetes; local accounts are disabled | Principals in `admin_principal_ids` are cluster admins |

**kubectl.** The cluster accepts only Entra ID tokens:

- With [kubelogin](https://azure.github.io/kubelogin/) installed:
  `az aks get-credentials -g rg-smartaks-dev -n aks-smartaks-dev` and then
  `kubelogin convert-kubeconfig -l azurecli`.
- Without kubelogin, run commands inside the cluster:

```bash
az aks command invoke -g rg-smartaks-dev -n aks-smartaks-dev --command "kubectl -n agents get agentevents"
# anything with quotes, $ or loops: put it in a script file
az aks command invoke -g rg-smartaks-dev -n aks-smartaks-dev --file check.sh --command "bash check.sh"
```

The `command invoke` pod has bash and kubectl, but no python or jq.

## Daily checks

1. **Ops portal.** Look at pending approvals, then at the agent timeline for escalations to `human`.
2. **Grafana:**
   - *Agent activity*: actions per agent, pending approvals, success and failure rate.
   - *Remediation log*: open incidents, MTTD and MTTR.
   - *Cluster overview*: nodes, utilisation, ingress errors and latency.
3. **Flux** should report everything Ready:

   ```bash
   kubectl get kustomizations,helmreleases -A
   ```

4. **Agents:**

   ```bash
   kubectl -n agents get deploy,pods        # in-cluster agents + ops portal
   kubectl -n agents get agentevents --sort-by=.metadata.creationTimestamp | tail -20
   ```

   For the Container Apps agents: `az containerapp list -g rg-smartaks-dev -o table`.
   They serve `/healthz` and `/status` on the internal environment, reachable only from the VNet. One way
   to call them is from the ops-portal pod, which has `ORCHESTRATOR_URL` set.

## Approvals

An approval request is an `AgentEvent` escalation to `human` with `requires_approval`. It appears:

- in Slack/Teams, as a message with Approve and Reject buttons;
- in the ops portal, under **Pending approvals**.

Both buttons open the portal: sign in, read the context (and Claude's reasoning, when the request came from
the LLM layer), add a comment and confirm. The requesting agent then runs the proposed action. All other
guardrails still apply after approval. Requests that nobody answers are **rejected automatically after 1
hour**.

Some requests carry no action:

- Security Agent findings are acknowledgements only; approving one changes nothing in the cluster.
- Messages starting with `[E2E]` come from integration-test workloads (`e2e-*`). Nobody needs to answer
  them: leave them to the 1-hour auto-reject.

## Controlling agents

**Per application:** use annotations on the Deployment. They are versioned in Git with the app.

| Annotation | Effect | Default |
| --- | --- | --- |
| `agents.io/min-replicas` | Floor that agents enforce and never scale below | `2` |
| `agents.io/max-replicas` | Ceiling agents never scale above; at the ceiling they escalate instead | `20` |
| `agents.io/protected: "true"` | No destructive action at all (no restarts, rollbacks or resource patches); Flux keeps Git's replicas and resources | off |
| `agents.io/scaling-strategy` | `conservative`, `aggressive` or `off` (observe only) | `conservative` |
| `agents.io/auto-rollback: "true"` | The Deployment Agent watches each new rollout and rolls back regressions | off |
| `agents.io/appinsights-role` | App Insights `cloud_RoleName`, used for error and latency baselines (otherwise ingress metrics) | none |
| `agents.io/queue-metric` | PromQL returning a queue depth, used as a scaling signal | none |
| `agents.io/max-memory` | Cap for automatic memory increases | `2Gi` |
| `agents.io/owner-channel` | The team's Slack/Teams channel. Recorded on bad-deploy notifications, **not routed yet**: everything goes to the platform webhook. | none |

Example:

```yaml
metadata:
  annotations:
    agents.io/min-replicas: "3"
    agents.io/max-replicas: "12"
    agents.io/scaling-strategy: "aggressive"
    agents.io/auto-rollback: "true"
    agents.io/max-memory: "1Gi"
    agents.io/owner-channel: "#payments"
```

**Per agent:**

- Thresholds and intervals live in the agent's ConfigMap (`agents/in-cluster/<agent>/manifests/configmap.yaml`)
  or, for Container Apps agents, in the `node_pool_agent`, `security_agent` and `orchestrator_agent`
  variables in tfvars. Change them in Git, not in the cluster: Flux reverts in-cluster edits. In-cluster
  agents read the ConfigMap at start, so restart the agent after Flux applies the change.
- **Dry run** (decide and log, change nothing):
  - in-cluster agents: `AGENT_DRY_RUN: "true"` in the ConfigMap;
  - Container Apps agents: `dry_run = true` in the agent's tfvars object.
- **Stop an in-cluster agent quickly** (break-glass):

  ```bash
  flux suspend kustomization agent-scaling      # otherwise Flux restores replicas within 10 min
  kubectl -n agents scale deploy/scaling-agent --replicas=0
  # later
  flux resume kustomization agent-scaling
  ```

  The Kustomizations are `agent-pod-health`, `agent-scaling`, `agent-deployment` and `ops-portal`.
- **Stop a Container Apps agent:** set `dry_run = true` in tfvars and apply. To stop it immediately,
  deactivate its revision; the next Terraform apply restores it.

## Agent-owned fields

The agents change some fields of `web-apps` objects on purpose. The `web-apps` Flux Kustomization
(`k8s-base/flux-system/web-apps.yaml`) has `spec.ignore` rules so Flux keeps the live value instead of
reverting it:

- `Deployment /spec/replicas`, except Deployments that are protected or have `scaling-strategy: off`;
- `Deployment /spec/template/spec/containers/0/resources`, except protected Deployments;
- `HorizontalPodAutoscaler /spec/minReplicas` and `/spec/maxReplicas`.

**Consequence:** once a Deployment exists, changing one of these fields in Git has no effect. To make a new
value take effect, do one of these:

1. **Patch it in the cluster** (quickest), and also change Git so new clusters get the same value:

   ```bash
   kubectl -n web-apps scale deploy/order-service --replicas=4
   kubectl -n web-apps set resources deploy/order-service --requests=memory=256Mi --limits=memory=512Mi
   ```

2. **Let Git win once:** in `web-apps.yaml`, remove the matching `ignore` entry and merge. Wait for the
   reconcile (`flux reconcile kustomization web-apps --with-source`), then restore the entry.
3. **Change the guardrail instead** when the agent keeps moving the value. For example, raise
   `agents.io/min-replicas`, or set `agents.io/protected: "true"` to give the fields back to Git for good.

The agents still act afterwards, within the annotations' bounds.

## Deploy blocks after a rollback

When the Deployment Agent rolls a Deployment back, it also:

- sets `agents.io/deploys-blocked` (with `-reason`) and `kustomize.toolkit.fluxcd.io/reconcile: disabled`
  on it, so Flux stops applying Git to that Deployment;
- notifies humans and raises an **unblock** approval request.

The fix goes through Git as usual. After the fix is merged, approve the unblock in the ops portal: the agent
removes both annotations, and Flux applies the new version. If the unblock request expired after its hour,
the agent raises a new one later. To unblock by hand, remove the two annotations:

```bash
kubectl -n web-apps annotate deploy/<name> agents.io/deploys-blocked- agents.io/deploys-blocked-reason- \
  kustomize.toolkit.fluxcd.io/reconcile-
```

## Logs and queries

The cluster's Log Analytics workspace (`terraform output log_analytics_workspace_id`) holds Container
Insights data and the Container Apps logs. App telemetry is in the App Insights resource's own workspace
(`rg-smartaks-shared`).

```kusto
// Agent logs (in-cluster), last hour
ContainerLogV2
| where TimeGenerated > ago(1h) and PodNamespace == "agents"
| project TimeGenerated, PodName, LogLevel, LogMessage
| order by TimeGenerated desc

// Out-of-cluster agents (Container Apps)
ContainerAppConsoleLogs_CL
| where TimeGenerated > ago(1h)
| project TimeGenerated, ContainerAppName_s, Log_s
| order by TimeGenerated desc

// Kubernetes Events the agents emitted on their targets (reason Agent<Action><Result>)
KubeEvents
| where TimeGenerated > ago(24h) and Reason startswith "Agent"
| project TimeGenerated, Namespace, ObjectKind, Name, Reason, Message

// Pods restarting in web-apps
KubePodInventory
| where TimeGenerated > ago(1h) and Namespace == "web-apps"
| summarize restarts = max(ContainerRestartCount) by Name
| where restarts > 0 | order by restarts desc
```

```kusto
// App Insights workspace: request errors and p99 latency per app (what the Deployment Agent compares)
AppRequests
| where TimeGenerated > ago(1h)
| summarize requests = count(), errors = countif(Success == false),
            p99_ms = percentile(DurationMs, 99) by AppRoleName, bin(TimeGenerated, 5m)
```

**Prometheus** for ad-hoc PromQL (7 days of data):
`kubectl -n monitoring port-forward svc/kps-prometheus 9090`. Older data is in the Azure Monitor workspace
(`terraform output azure_monitor_workspace_query_endpoint`). Grafana's Explore view can query both.

**The orchestrator's incident log** is in table `incidents` of the agent-state storage account
(`terraform output incident_log_table_endpoint`). It is also served as JSON at the orchestrator's
`/incidents`. LLM prompts and responses are in the blob container `llm-audit` of the same account.

## Store data: DocumentDB and RabbitMQ

Both run as single-replica StatefulSets on Premium SSD volumes in `web-apps`, annotated
`agents.io/protected: "true"`. The agents never restart them, change their resources or touch their PVCs.
The credentials are in Key Vault (`store-db-username`/`-password`, `store-mq-username`/`-password`).

**Orders (DocumentDB, MongoDB API, TLS on port 10260):**

```bash
kubectl -n web-apps port-forward svc/documentdb 10260:10260
mongosh "mongodb://localhost:10260/?tls=true&tlsAllowInvalidCertificates=true" -u <user> -p
> use orderdb
> db.orders.countDocuments()
```

**The queue (RabbitMQ management UI):** run
`kubectl -n web-apps port-forward statefulset/rabbitmq 15672`, then open `http://localhost:15672`.

**Retention.** The CronJob `order-cleanup` (`k8s-base/web-apps/order-cleanup.yaml`) runs every night at 02:30
UTC. It deletes orders older than **30 days** in batches, whatever their status.
- Orders have no timestamp field: the cutoff uses the creation time stored in each order's ObjectId
  `_id`.
- It reuses the DocumentDB image, which includes `mongosh`, and reads the credentials from the Key Vault
  files mounted by the CSI driver.
- Its settings live in the `order-cleanup` ConfigMap in the same file: `RETENTION_DAYS`, `BATCH_SIZE`, and
  `DRY_RUN` (count only, delete nothing). Change them in Git.

```bash
kubectl -n web-apps get cronjob order-cleanup                                       # last schedule
kubectl -n web-apps create job --from=cronjob/order-cleanup order-cleanup-manual    # run now
kubectl -n web-apps logs job/order-cleanup-manual   # "N orders, M older than 30 days ... deleted M"
kubectl -n web-apps delete job order-cleanup-manual
```

A failed run raises kube-prometheus-stack's standard `KubeJobFailed` alert. Finished runs are kept for a
week, for their logs.

## Stopping and starting the store's data flow

`virtual-customer` places orders and `virtual-worker` completes them
(`k8s-base/web-apps/load-generators.yaml`). They are the on/off switch for the store's traffic. Their
replicas stay under Git's control (`scaling-strategy: off`), so:

- **Stop:** set `replicas: 0` on both Deployments in Git and merge. Flux applies it within 10 minutes; to
  apply it sooner, run `flux reconcile kustomization web-apps --with-source`.
- **Start:** set them back to `1`.

With no traffic, the Scaling Agent scales the services down toward their `min-replicas`, and the Node Pool
Agent may lower the workload pool's autoscaler max.

## The LLM layer

- **Status:** call `GET /llm` on the orchestrator. It reports whether the layer is enabled, the calls in the
  last hour and today's spend. Grafana's *Agent activity* dashboard shows the same.
- **Limits** (tfvars `llm`): `max_calls_per_hour` (10), `timeout_seconds` (30), `min_confidence` (0.7) for
  running a plan automatically, `daily_spend_alert_usd` (10), `anomaly_interval_hours` (4).
- **Turn it off:** set `foundry_account = ""` and apply. Unmatched escalations then go straight to a human,
  and nothing else changes. The ops portal chat is off when its `FOUNDRY_BASE_URL` is empty.
- **Audit:** every prompt, response and outcome is in the `llm-audit` blob container.

## Secrets

All secrets are in Key Vault. Pods read them as files through the CSI Secrets Store driver. Seed or rotate
them with `terraform/bootstrap/platform-secrets.ps1 -KeyVault <name> [-Rotate]`. Webhook URLs are passed
in environment variables, never on the command line:

```powershell
$env:SLACK_WEBHOOK_URL = '<incoming webhook URL>'
./terraform/bootstrap/platform-secrets.ps1 -KeyVault <key vault name>
Remove-Item Env:SLACK_WEBHOOK_URL
```

Agents read webhook files on every send, so a rotated webhook needs no restart. Other mounted secrets take
effect when the pod restarts. The Security Agent reports secrets older than 90 days.

## Integration tests

Run them from GitHub: **Actions → integration-tests → Run workflow**. The inputs are an image tag (default
`latest`), the scenarios (default all: `platform kill_pods oom broken_image overload`) and `keep`, which
leaves the test workloads in place for debugging. A run takes about 20–25 minutes and cleans up after
itself.

From a machine with cluster access:

```bash
cd agents/integration-tests
az aks command invoke -g rg-smartaks-dev -n aks-smartaks-dev --file run.sh --command "bash run.sh start latest oom"
az aks command invoke ... --file run.sh --command "bash run.sh status <run id>"
az aks command invoke ... --file run.sh --command "bash run.sh logs <run id>"
az aks command invoke ... --file run.sh --command "bash run.sh cleanup <run id>"
```

The agents respond for real. Expect `[E2E]` Slack/Teams messages and approval requests, and leave those to
expire.

## Changing infrastructure

- **Every change goes through a pull request.** CI posts a plan summary (changed resources and counts) as a
  PR comment, with the full plan in the masked workflow log; merging applies it. Without CI, `azd provision`
  applies the working copy.
- **Read the plan:** the `dev` environment has no required reviewers, so the reviewed plan is the only gate.
- **Agent image tags** in `terraform/agent-images.auto.tfvars.json` and in the agents' `kustomization.yaml` files are
  written by CI (`deploy-agents.yml`). Don't edit them by hand except to roll back: commit the previous tag
  and merge.
- **Node pool bounds:** Terraform ignores `node_count` and `max_count` on the workload pool, because the
  autoscaler and the Node Pool Agent own them. To change the bound, run `az aks nodepool update` and update
  the agent's `POOL_BASELINE_MAX`.
- **Kubernetes upgrades** are proposed by the Node Pool Agent when the cluster falls to N−2, and need
  approval. Afterwards, update `kubernetes_version` in tfvars to match.
- **To run Terraform locally:**

  ```bash
  azd provision --preview        # with azd: plan with the azd environment's settings
  # or by hand, with a filled-in, git-ignored copy of the template:
  terraform -chdir=terraform init -backend-config=<backend.hcl>
  terraform -chdir=terraform plan -var-file=environments/dev.local.tfvars
  ```

  Your account needs Storage Blob Data Contributor on the state account.
