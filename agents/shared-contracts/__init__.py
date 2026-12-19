"""Contracts shared by every agent (in-cluster and out-of-cluster).

Pure data models and pure functions only: no Kubernetes or Azure API calls here,
so the same rules are evaluated identically everywhere (including on LLM output).
"""
