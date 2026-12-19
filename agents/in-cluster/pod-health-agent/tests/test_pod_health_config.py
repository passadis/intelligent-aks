from pod_health_agent.config import Config


def test_defaults_match_claude_md():
    c = Config.from_env({})
    assert c.loop_interval_seconds == 30
    assert c.watched_namespaces == ("web-apps",)
    assert (c.crashloop_restart_threshold, c.crashloop_escalate_threshold) == (5, 10)
    assert (c.restart_window, c.restart_window_threshold) == ("15m", 3)
    assert c.oom_memory_increase_pct == 25.0
    assert (c.pending_scale_seconds, c.pending_escalate_seconds) == (120, 300)


def test_from_env_overrides():
    c = Config.from_env(
        {
            "WATCHED_NAMESPACES": " web-apps, shop ,",
            "LOOP_INTERVAL_SECONDS": "10",
            "OOM_MEMORY_INCREASE_PCT": "15.5",
            "DEFAULT_MAX_MEMORY": "4Gi",
            "PROMETHEUS_URL": "http://prom:9090",
            "CRASHLOOP_RESTART_THRESHOLD": "",
        }
    )
    assert c.watched_namespaces == ("web-apps", "shop") and c.namespace_regex == "web-apps|shop"
    assert (c.loop_interval_seconds, c.oom_memory_increase_pct, c.default_max_memory) == (10, 15.5, "4Gi")
    assert c.prometheus_url == "http://prom:9090"
    assert c.crashloop_restart_threshold == 5  # empty value -> default
