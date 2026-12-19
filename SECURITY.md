# Security policy

## Reporting a vulnerability

Please **do not open a public issue** for a security problem.

Report it privately through GitHub: on this repository, open **Security → Report a vulnerability**
(private vulnerability reporting). Include what you found, how to reproduce it, and the impact you expect.
You will get an acknowledgement within a week, and we will agree on a disclosure date once a fix is ready.

## Scope

In scope: the code and configuration in this repository, such as

- the agents and their guardrails (an agent taking a destructive or approval-required action on its own,
  an LLM plan bypassing validation);
- the ops portal (authentication, authorization of approvals, cross-site request forgery);
- Terraform, Kubernetes manifests and CI workflows (excessive permissions, secrets reaching Git, logs or
  the Terraform state).

Out of scope: vulnerabilities in third-party components (report them upstream: AKS, Flux, the AKS Store
Demo images, Python packages), and findings that need an already compromised Azure subscription or
cluster-admin access.

## Supported versions

Only the latest commit on `main` is supported. This is a reference implementation: review it and run your
own security assessment before using it in production.

## Handling secrets

The design keeps secrets out of Git, ConfigMaps, environment variables and the Terraform state (Azure Key
Vault with the CSI Secrets Store driver, managed identities and OIDC federation). If you find a secret in this
repository or its history, report it as above.
