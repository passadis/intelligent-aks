"""Orchestrator Agent (CLAUDE.md Step 15): out-of-cluster (Azure Container Apps), always running.

Reads every AgentEvent, correlates escalations across agents and keeps the incident log in Azure Table
Storage. Rule-based; the Phase 4 LLM reasoning layer plugs in where no rule matches.
"""

AGENT_NAME = "orchestrator-agent"
